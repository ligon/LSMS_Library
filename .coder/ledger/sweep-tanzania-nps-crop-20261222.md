# Prior-Art Ledger: Tanzania NPS plot tables, both seasons (GH #2097, ruling A2); stage 2 `crop_production`

**Search tier used:** ripgrep and git. The GitNexus MCP server did not
connect this session (CONNECTION_CLOSED), so `rg` call-site sweeps replace
`gitnexus_impact`. Inherits [STANDING](STANDING.md), the stage-1 ledger
[sweep-tanzania-nps-plots-20261221](sweep-tanzania-nps-plots-20261221.md)
and the [GH #2097 acquisition ledger](2097-tanzania-nps-agriculture.md).
Paths under `T/` are relative to `lsms_library/countries/Tanzania/`.

**Status: S2-Q1 to S2-Q10 ruled (§6), S2-Q7 as option (a). The
`crop_production` build is done and verified (§6, "Stage-2 build:
verification").** Landed on the branch: tenure ruling 1, F2 and F4
(`793012dfc`), S2-Q9 (`bb1862bbb`), S2-Q10 (`55887c4b0`) and S2-Q8
(`041951863`); the build follows them. PR #2270 (opened at `1def960b5`,
review `bac7367e`: APPROVE). The month-parser token for the original rounds
was ruled "register" on 2026-12-22, built, and then deferred by the
maintainer the same day; it is reverted on the branch (§6, "Parser token:
built, then deferred"). The review's findings are in §6, "#2270 review".
Questions are numbered S2-Q*n* so they do not collide with stage 1's Q1-Q7,
which this ledger cites as "stage-1 Q*n*".

Stacked on stage 1: branch `sweep/tanzania-nps-crop-20261222` from
`dfcf0b048`, the head of PR #2245 (`sweep/tanzania-nps-plots-20261221`), in a
new clone at `/local/job43405246/tz-crop-20261222`. [2026-12-22: #2245 is
merged (`0723ee08b`); this branch merges GitHub development `e4b80dc3b` at
`7bf0ff3ae` (no conflicts), so the diff against development is stage 2
only. Checks on that tree: §6, "Stage-2 build: verification".] The clone is on the
coordinator's slice (n4255), where editing happens. Every build, read and test
runs on the compute node (job 43638242, n0175) through `step.sh` from the
mirror, in private roots `/local/job43638242/data/tzcrop-*`.

Every count in §4 and §6 is a NATIVE read of the held release members
(`get_data_file` + `pyreadstat`, raw codes, no missing-code decoding), base
`dfcf0b048`. The household join follows stage 1's key rule (exact
`(round, r_hhid)` membership in `upd4_hh_a.dta`, the two BID p.14 round-3
corrections, ambiguity against `_/updated_ids.json`). "Stage-1 rows" are the
output of `tanzania_nps_plots.build_round_plot_features` at `dfcf0b048`, with
raw household keys: 30,828 rows (R1 5,128 long / 1,407 short; R2 6,038 /
1,408; R3 7,447 / 1,692; 2014-15 5,634 / 2,074).

Scripts: `/global/scratch/users/ligon/tmp/sue-compute/scripts-tzcrop/`
(`inv.py`, `m1.py`-`m9.py`, `stub.py`, `qx.py`). Outputs:
`.../out/tzcrop-{inv,m1,...,m9,stub2,stub3,stub4,qx2}/`; questionnaire text
extracted with pypdf into the session scratchpad. `m4`-`m9`, `qx` and the stubs
were added after the first ledger commit `b2f6b1b8f`, on review; `stub*` run at
`b2f6b1b8f` (content-identical to `dfcf0b048` outside this ledger).

## §1 Task, restated

The maintainer made #2097 a priority (2026-12-22) and filed its acceptance
checklist as #2266. Stage 2 is `crop_production` from the original NPS
releases: rounds 1-4 (WB 76, 1050, 2252, 2862) and the 2014-15 Extended
release (WB 3455). It covers both seasons, does rounds 2-4 before round 1, and
carries the `season` index level. Every stage-1 ruling binds where it applies
(A2; stage-1 Q1-Q7; the four review rulings of 2026-12-21). The #2266 rows naming
`crop_production` bind: #2117 (crop shares, extreme harvested areas), #2119
(impossible perennial years) and #2107 (`ag3b_76` labels). The table is
re-enrolled under #1831 as stage 1 did for `plot_features`.

In the library's terms: Tanzania `crop_production` is a script-path table
(`materialize: make`). Its country index is `(t, i, plot_id, j,
production_obs)`, and only 2019-20 and 2020-21 build it, from 4A (long rains)
and 6A/6B (perennials) with sales 5A/7A/7B. `2008-15/` builds nothing, and
`Independent Wave Leaves` certifies that it does not (`absent_alias_groups`).

## §2 Existing machinery (this task's area)

| symbol | where | what it does | tests | reuse |
|---|---|---|---|---|
| `crop_production_for_wave` | `T/_/tanzania.py:1165` | stacks 4A/6A/6B at `(t,i,plot_id,j,production_obs)`; `Quantity` 0 where the harvest gate is 2; `u='kg'`; `harvest_month` via `_months_to_int`; attaches a sale where `(i, code, module)` is on ONE plot; **raises** on a repeated native coordinate; `production_obs='reported:'+{4A,6A,6B}+':'+code` | `test_gh637_tanzania_unit_grain`, `test_tanzania_crop_markers`, the #905 oracle files | call for the modern long rows unchanged; it cannot carry `season`, 4B, or repeated records, and its whole module is digest-pinned (stage-1 Phase 5), so the new logic goes in a new module |
| `_months_to_int` | `T/_/tanzania.py` | `parse_datetime(kind='month')`; masks 0 only for 4A `ag4a_24_2` | same, plus `_MONTH_AUDIT_EDITS` exact-text hunks | first planned as not for 2008-15 (it cannot pass `wave_folder`). Used after all: the GH #1045 scope test (`test_every_spec_and_script_call_is_on_the_tables_list`) refuses a direct `parse_datetime(` in a new crop module, and registering one in `_INTERNAL_MONTH_OPERANDS` moves 29 countries' hashes (§6 D11). The new module masks first and calls it; a round's report names its logical wave as its folder, which `wave_datetime_audit` (YAML path only) never filters for a script wave |
| `_hh_crop_sales.derive_hh_crop_sale_attachment` | `T/_/_hh_crop_sales.py` | #1457: every unattached sale on ONE `plot_id='Farm-level'` row, token of the sale record, `Unit_sold='kg'`, key `hh-crop-sale-single-row` | `test_gh1457_tanzania_multi_plot_sales` | extend: `_HOUSEHOLD` / `_FILE_NAME` name the modern waves only; its docstring says 2008-15 never reaches it |
| `_crop_labels` / `harmonize_crop` | `T/_/tanzania.py:933`, `T/_/categorical_mapping.org:722` | code -> Preferred Label; unmapped -> `crop_<code>` | `test_tanzania_crop_markers` | reuse; four R2 codes are unmapped (§4 I12) |
| `tanzania_nps_plots` (stage 1) | `T/_/tanzania_nps_plots.py` | `SOURCES` (md5-pinned members), `COVER`, `_cover_keys`, `_ambiguous`, `derive_corrected_y3_hhid`, `_plot_text`, `_text_key`, `_missing`; `key_rows` refuses repeated `(i, plot_id)` | `test_gh2097_tanzania_nps_plot_features` | reuse the key helpers; `key_rows` is plot-grain, so crop keying is its own function |
| `SourceMember` | `lsms_library/data_info.yml:745` (plot_features), stage-1 D3 | names the catalogue and member a row came from | stage-1 tests | add to `crop_production` |
| `season` level | `data_info.yml:160` (crop_production index_info), `:391` sentinel `unknown_season`, `Columns: crop_production.season` (`:1616`) | registered already for `crop_production` | `test_feature_canonical_index` | add to Tanzania's declared index; the `season` note still says only Uganda and GhanaSPS carry one |
| `/row:<n>` suffix | `data_info.yml:41-47` grammar; `Malawi/_/malawi.py:2486` `_production_obs_of_sale` | a repeated native ID suffixes EVERY occurrence with `/row:<n>`, the zero-based order within household and code | Malawi crop tests | reuse for repeated records (§6 D4) |
| #1831 owned leaves | `T/_/data_scheme.yml:11-18`; `country.py` `_owned_tanzania_upd_absences` (:7976), `_owns_tanzania_old_crop_answer` (:8090), `_OwnedWaveScope.admits` (:571) | the crop entry certifies `2008-15` produces nothing and pins the country script as `old_answer_compiler` | `test_gh1831_tanzania_crop_publication`, `..._crop_alias_publication`, `..._old_crop_answer` | stage-1 ruling 4 pattern: drop the alias and the compiler pin, pin three folders |
| month audit (GH #1045) | `datetime_parse._INTERNAL_MONTH_OPERANDS` (Tanzania modern only), `_date_receipt_columns`, `country.py:11119` (`known = {'2019-20','2020-21'}`, strict private Make) | strict-date receipts for the modern crop months | `test_gh1045_tanzania_crop_make_scope` | measure what `LSMS_DATE_STRICT` does with a 2008-15 leaf before deciding anything (§6 D11) |
| WB prior art | `reference/lsms-isa-harmonised/.../TZA_NPS{1,2,3,4,4_refresh}.do` | reads 4A, 5A, 6A, 6B, 7A, 7B only (no 4B, no 5B); R1 `harvest_kg = rowtotal(s4aq15, s6aq8, s6bq8)` | -- | point of comparison only; its sum across recall windows is what #637 forbids |

## §3 Definitions and conventions in force

- `production_obs` (#637, #1198): `reported:<module>:<native crop code>`, on
  every row. Modules are the questionnaire sections. A repeated native ID
  suffixes every occurrence with `/row:<n>` (`data_info.yml:41-47`). The
  coordinate is not a panel entity.
- #637 Decision 5: the seasonal and a perennial record of one code on one plot
  stay separate. A sale attaches only within its own module (5A->4A, 5B->4B,
  7A->6A, 7B->6B).
- #1457: a sale not on exactly one row of its module goes on ONE
  `plot_id='Farm-level'` row with no `Quantity`/`u`, `Unit_sold='kg'`, token of
  the sale record, key `Tanzania::crop_production::hh-crop-sale-single-row`.
- `u='kg'`: every NPS harvest and sale quantity is asked in kilograms
  (CONTENTS:2443). A recorded 0 keeps `u='kg'` (#637 ruling 2026-10-23).
- Season (stage-1 Q1/Q7): index level `season`, values `long rains` /
  `short rains`; `unknown_season` is the assembly sentinel for countries with
  no season.
- Keys (stage-1 D4): `i` is the round's native household key, kept only on
  exact cover membership, framework `id_walk` after; `plot_id` is the native
  `plotnum` text.
- Derived values are first-class and registered; core never aggregates.
- Site Q screens `Quantity`, `Quantity_sold`, `Sale_price` and never changes a
  value.

## §4 Idiosyncrasies (named, counted)

`T/_/CONTENTS.org` re-read for this table. Each item names the idiosyncrasy;
CONTENTS line numbers are at `dfcf0b048`.

**I1. The question numbers move between rounds, and modern `ag4a_27` is a
different question.** Harvest gate / area harvested / end month / kilograms:
R1 `s4aq1/8/11_2/15`; R2 `ag4a_06/08/11_2/15`; R3, R4, Extended
`ag4a_19/21/24_2/28`; 4B the same with `4b`. The modern colmap reads
quantity from `ag4a_27`. In R3, R4 and Extended `ag4a_27` is "What fraction of
the crop remains to be harvested" (44 / 33 answers): reusing the modern colmap
would serve a fraction as kilograms. Perennial kilograms are 6 Q8 in R1-R2,
Q9 in R3-R4 (`fields.md`; `ag6a_08` R2 "harvested in the past 12 months").

**I2. Rows with no crop code.** Padding rows carry the plot but no `zaocode`:
4A R2 2,205 / R3 2,249 / R4 1,541 / Ext 452; 4B R2 4,951 / R3 4,225 / R4 2,848
/ Ext 851; 6A, 6B, 5A-7B likewise (e.g. R4 6A 2,239). R1 has 1 (4A) and 2
(4B). Measured (`m4`): none carries a crop name, and none answers a served
field, except three rows: R3 6A 1 (quantity `ag6a_09` and `ag6a_10`), R3 5A 1
(`ag5a_23`, `ag5a_29`, `ag5a_33_1`; no quantity sold) and R4 4A 1 (the harvest
gate `ag4a_19` only). R4 6B has 1 row with a crop name and no answer. In the sale sections, R4 7A
1 and R4 7B 3 uncoded rows answer side questions (`ag7a_08`/`_13`,
`ag7b_02`/`_08`/`_09`/`_13`), but no uncoded sale row carries sold kilograms
or value. These rows are counted and dropped (stage-1 precedent: rows
without a plot key, CONTENTS:5290; D14); they are named in the build report
and CONTENTS.

**I3. Repeated native records, which the modern code cannot represent.**
`(household, plot, crop code)` repeats within one module. Rows in repeated
groups, after keying (groups in brackets):

| | 4A | 4B | 6A | 6B |
|---|---|---|---|---|
| R1 | 0 | 0 | 0 | 6 (3) |
| R2 | 0 | 0 | 0 | 357 (152) |
| R3 | 11 (5) | 0 | 24 (12) | 105 (44) |
| R4 Refresh | 12 (6) | 2 (1) | 10 (5) | 20 (9) |
| Extended | 0 | 0 | 2 (1) | 4 (2) |

Total 553 rows in 240 groups. Codes: 304 Timber and 303 Firewood/Fodder
dominate (R2 6B: 85 and 58 groups), then 998 Other. The crop-name text
differs in 151 of R2's 152 groups (several tree species under one code), but
not everywhere: Refresh 4A has three maize (11) groups, its names differ in
2 of 6 groups and its quantities in all 6. No group is a byte-identical
duplicate. Sales repeat on
`(household, code)` too: R2 7B 12 rows, R3 5A 9 / 7A 17 / 7B 56, R4 5A 6 / 5B 2
/ 7A 10 / 7B 9, Extended 7A 2. **This contradicts CONTENTS:3575** ("Two lines
of one crop on one plot cannot happen here. A module has one row per
(household, plot, crop code), a repeat raises.") That holds for 2019-20 and
2020-21; it does not hold for the original releases. CONTENTS:24-26 already
says `(y3_hhid, occ)` repeats in R3 6B/7B; `occ` exists only in R3, R4 and
Extended. In R2 7B, 3 of the 6 repeated `(household, code)` sale groups differ
in `memid` ("roster ID of tracking target from NPS year 1"), so some repeats
are records of different tracked members; D4 keeps them apart either way.

**I4. Season wording in labels is copied (CONTENTS:108-121, #2107).** R2 4B
`ag4b_06`, R3/R4 4B `ag4b_19`/`ag4b_21` and R4 5B `ag5b_01` name the long rainy
season; R1 `s5bq1` says LongRainy08. The season comes from the section (4B,
5B), never from label text. `ag3b_76` (#2107) is a plot-date question and
`crop_production` does not read it.

**I5. Harvest end month 0 means "harvest not finished", in every round.**
R3, R4 and Extended label 0 "HARVEST NOT YET COMP"; R1 and R2 leave it
unlabelled, so for R1 and R2 the reading rests on the cross-tab below, not
on a label. Every other 4A/4B month value is 1-12 or blank in every round. Month 0 against the finished-harvest answer (No / total 0s):

| | R1 | R2 | R3 | R4 | Ext | 2019-20 | 2020-21 |
|---|---|---|---|---|---|---|---|
| 4A | 77 / 84 | 29 / 34 | 32 / 32 | 22 / 23 | 10 / 11 | (modern 4A: 4A rule) | |
| 4B | 86 / 87 | 5 / 6 | 12 / 15 | 29 / 29 | 6 / 6 | 3 / 3 | 24 / 24 |

**I6. Perennial end-month codes with no calendar meaning.** The perennial
`harvest_month` is the end month of the last completed production period
(modern colmap `ag6a_07_4`). R1 and R2 code it 0, unlabelled; the value label
"***Undefined Label" is on the YEAR fields (`s6aq7_yrstart`/`_yrend`,
`ag6a_07_1`/`_3`), where 0 also occurs (R2 6A end year 0 on 1,609 of the
month-0 rows). R3, R4 and Extended code it 99 (#2119; CONTENTS:156-160); of
those 6,438 rows, 6,320 carry end year 9999 and 118 a calendar end year
(R3 53, R4 54, Extended 11). #2119 counts R3 and R4 Refresh only (10,579
cells); the 569 end-year 9999 cells on Extended's month-99 rows are outside it, so this table
extends #2119's rule to Extended. Every other perennial month value is 1-12
or blank:

| | R1 6A | R1 6B | R2 6A | R2 6B | R3 6A | R3 6B | R4 6A | R4 6B | Ext 6A | Ext 6B |
|---|---|---|---|---|---|---|---|---|---|---|
| code | 0 | 0 | 0 | 0 | 99 | 99 | 99 | 99 | 99 | 99 |
| rows | 1,159 | 1,232 | 1,643 | 2,236 | 1,563 | 2,226 | 851 | 1,218 | 238 | 342 |
| of which kg = 0 | 683 | 805 | 1,039 | 1,578 | 1,268 | 1,847 | 668 | 986 | 197 | 301 |
| of which kg > 0 | 476 | 427 | 604 | 658 | 294 | 378 | 182 | 232 | 41 | 41 |

The code marks most trees with no harvest (683 of R1 6A's 687 zero-kg rows
carry it), but not only them. #2119: "Check for producer guidance before
assigning a reason". 2019-20 and 2020-21 have neither code.

**I7. The original perennial forms have no "harvested?" gate.** Modern 6A/6B
ask `ag6a_06a`/`ag6b_06a` and #637 zeros NA quantities from it. R1-R4 record 0
kg directly (R1 6A 687 zeros, R3 6B 1,863). Served as recorded, `u='kg'`.

**I8. Short-rains crop rows on plots that stage 1 gives no short-rains row.**
4B rows against stage-1 `(t, i, plot_id, 'short rains')`: R1 55 of 2,026 miss
(53 have a long-rains row; harvest gate 23 yes, 30 no, 2 blank; 23 positive
kg), R2 4 of 1,791 (all harvested), R4 1 of 1,287, R3 and Extended 0. Split by
what Section 3B records for the plot (`m4`): 58 sit on plots whose 3B row is
present and answers "not cultivated in the short rains" (R1 53, R2 4, R4 1),
all plots already listed in 3A; 2 (R1) sit on plots absent from 3B, which have
no stage-1 row in either season. Stage 1's R1-R4 rule (stage-1 Q2) gives a
short row to plots 3B says were cultivated in the short rains, plus new plots;
4B is a second witness that contradicts 3B on these 58. Every 4A row matches a
stage-1 long-rains row in every round. The modern waves have no such rows:
every 4A and 4B crop record of 2019-20 (1,379 / 290) and 2020-21 (5,606 /
1,129) matches a served `plot_features` row of its season at `dfcf0b048`
(`m5`). That is not because the modern gate reads 4B (it reads the roster
`ag2a_05a` and 3B): 4B records sit only on plots 3B took up (`m6`: 2019-20
274 on plots both instruments support and 16 on 3B-only plots; 2020-21 1,036
and 93; none on a roster-only plot).

**I9. Perennial rows on plots with no stage-1 row in either season.** R1 6A 3
and 6B 7, R4 6A 1. All other perennial rows sit on a plot with a long row, a
short row or both (R1 6A: 1,850 long only, 1,410 both, 10 short only).

**I10. Sales are keyed by household and crop, not plot (#1457).** Columns
confirmed from the release labels: sold kilograms and value are Q2/Q3 in
5A/5B (`s5aq2`/`s5aq3`, `ag5a_02`/`ag5a_03`, ...) and Q3/Q4 in 7A/7B
(`s7aq3`/`s7aq4`, `ag7a_03`/`ag7a_04`, ...) in every round. Sold records by
where the code sits in its own harvest module:

| | one plot | two+ plots | no harvest row |
|---|---|---|---|
| R1 5A / 5B / 7A / 7B | 1,186 / 184 / 509 / 489 | 342 / 52 / 122 / 164 | 1 / 0 / 0 / 0 |
| R2 | 1,343 / 315 / 607 / 546 | 453 / 129 / 138 / 221 | 4 / 0 / 1 / 0 |
| R3 | 1,775 / 352 / 672 / 627 | 557 / 143 / 195 / 294 | 1 / 0 / 0 / 0 |
| R4 Refresh | 1,357 / 199 / 380 / 339 | 441 / 97 / 100 / 137 | 1 / 0 / 0 / 0 |
| Extended | 336 / 43 / 117 / 107 | 119 / 22 / 24 / 56 | 3 / 0 / 0 / 0 |

"One plot" counts plots, as #1457 does; under I3 a plot can hold two records
of the code. CONTENTS:2486 ("every sale has a harvest row in its own module (0
orphans)") holds for the modern waves; the originals have 11.

**I11. Off-roster sale records (CONTENTS:95-97, #2113).** R1 5B: 25 records
of 12 households are in neither cover. CONTENTS says "Keep the rows when
attaching household covariates." Stage 1's key rule withholds and counts a
household outside the cover. These households have no 4A or 4B rows (every
4A/4B row of R1 is inside the cover).

**I12. R1 5B kilograms look 100 times too large (#2201, CONTENTS:3582-3623).**
The rule recorded there: serve the sold and buyer kilograms as recorded, flag a
sale above its harvest (and buyer kilograms at 100 times the total) in a
report-only check, never divide by 100. #2201 points to checklist #2258, which
overlaps #2266.

**I13. Crop codes against `harmonize_crop`: four unmapped, one mislabelled.**
Every release value label of `zaocode` (R1-R4, Extended) was compared with
`harmonize_crop`'s `Crop` column (full print). For 2019-20 and 2020-21 only
codes 212, 85 and 213 were checked (`m8`; 2019-20 labels its codes with list
positions, e.g. 212 = "93").
- Unmapped codes that carry rows, all R2: 4A 102 (1 row, no value label);
  6A 213 "Soursop" (88 harvest rows, 83 sale rows in 7A); 6A 997 and 6B
  995/996/997 "Other". 85 "Lime/lemon" (R1, R2) is unmapped and carries no
  row.
- **Code 212 is vanilla, not "Other Fruit".** Every release that labels it
  says vanilla ("Vanilla" R1, R2; "VANILLA" R3, Extended; "vanilla" R4,
  2020-21). `harmonize_crop` has `212 | Other Fruits | Other Fruit`. Rows:
  R1 6A 1 / 7A 1, R2 6A 1 / 7A 1, R4 6A 1 / 7A 1 (crop name "VANILLA"),
  2019-20 6A 1, 2020-21 6A 12 / 7A 2. So the modern waves serve 13 vanilla
  harvest rows as `Other Fruits` today. The table's other spices (18, 27,
  61, 64, 65, 66) are `Spices (crop)`.
- Every other difference is a spelling ("Sweet Potatos", "Cardammon",
  "Graptefruit") or a Swahili name in R2 (18 "Pilipili manga", 63 "Ukwaju",
  64 "Mdalasini", 65 "Kungumanga", 66 "Mkarafuu", 68 "Mbalungi", 69
  "Fenesi", 38 "Matofaa") for the same crop, plus 998 "OTHER (SPECIFY)". I
  cannot confirm R2's 39 "Embe ng'on'go (Sakua)" (table: Star Fruit); it maps
  to `Other Fruits` either way.

**I14. Extreme and literal values.** R2 4A has a 6,000,000 kg harvest; one R2
6B quantity and one R2 7B sold quantity are literally 9999 (#2119's "two R2
harvest or sale quantities", which "need their own evidence"). A Site-Q-like
count (100 x p90 of positive kg per round and crop code, 30+ rows) names
R1 6, R2 6, R3 5, R4 1, Extended 0. Site Q itself will name them on read; no
value changes.

**I15. #2117: planted shares and harvested areas.** R1 `s4aq4` mixes codes
1/2/3 with two literal 0.25 (a fraction in a coded field). Plots whose crop
shares sum above 1 with no intercropping: R1 42 (4A) / 2 (4B), R2 30 / 7, R3
64 / 12, R4 45 / 4, Extended 10 / 1. Area harvested against the plot's
GPS-else-estimate area: above 10x on 12 / 48 / 60 / 34 / 11 4A rows (R1, R2,
R3, R4, Extended). #2117's own count (farmer acres, whole-plot reports) is 171
rows at 4x or more. The modern `crop_production` serves neither share nor area.

**I16. Refresh and Extended are separate releases in separate folders.**
Extended is `2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/*.DTA`,
read through a source view, not `NPS-R4/` (CONTENTS:5182). Disjoint households.

**I17. The two round-3 key corrections (BID p.14) reach crop rows.** 1 row in
R3 4A and 1 in R3 5A are served under the corrected key; stage 1 registered
the derivation for `plot_features` only.

**I18. Perennial intercropping is asked about the long rainy season.**
`s6aq5` / `ag6a_05` / `ag6b_05`: "Was cultivation intercropped during the past
long rainy season?" on a 12-month record. Served as `intercropped`, as in the
modern waves.

**I19. Stale text.** `T/_/crop_production.py`'s docstring (2008-15 "has no
source"), `_hh_crop_sales.py`'s ("2008-15 ... never reaches this"),
CONTENTS:2229-2233 (`plot_features` "deferred") and the `season` note in
`data_info.yml` ("only Uganda and GhanaSPS"). Each is corrected in the build.

**I20. The modern 4B and 5B are held and unread.** 2019-20 `AG_SEC_4B` 290
records, `AG_SEC_5B` 183 (45 sold); 2020-21 `ag_sec_4b` 1,129 (991 with an area
harvested), `ag_sec_5b` 784 (259 sold). The modern crop code column is
`cropid`, and the 4B quantity is `ag4b_28` (2019-20's 4B gate label says "long
rainy season 2018"; 2020-21's says "last short rainy season").

**I21. The modern roster's short-rains "yes" is a use question in the
printed instrument and a cultivation question in the release label.** Both
modern agriculture questionnaires (2019-20 `nps_sdd_agriculture_qx`, 2020-21
`nps_agriculture_qx_y5`, Section 2A column A) print "DID YOU ALSO USE THIS PLOT
IN THE SHORT RAINY SEASON?"; the release labels `ag2a_05a` "Has any household
member cultivated this field also in the short rainy season?". Section 3B Q2
asks "How did you use this plot during the last completed short rainy season?"
(CULTIVATED 1, RENTED OUT 2, GIVEN OUT 3, FALLOW 4, FOREST 5, OTHER 6), so in
the instrument's own vocabulary "use" includes renting out, fallow and forest.
Section 4B says "PLEASE LIST ALL PLOTS CULTIVATED DURING THE LAST COMPLETED
SHORT RAINY SEASON"; the paper form names no filter, but in the data 4B holds
records only on plots 3B took up. On the 925 plots that only the roster
puts in the short rains (`m6`, `m7`, at `3052d06b9`):

| | 2019-20 | 2020-21 |
|---|---|---|
| roster-only short rows | 197 (137 households) | 728 (525 households) |
| their 3B row | present, unanswered (`ag3b_03` blank, `m7`; the stage-1 review found all seven columns read blank) | `ag3b_00` "Was plot cultivated in short rainy season 2019 or 2020?" = **No** on all 728 |
| 4B records on them | 0 | 0 |
| 4A (long rains) records on the same plots | 225 | 686 |
| 6A / 6B (12-month) records on the same plots | 206 / 182 | 662 / 378 |
| households with any 5B record (any crop, any plot) | 8 of 137 | 73 of 525 |

So nothing in `crop_production` joins to these rows on
`season = 'short rains'`; their plots' long-rains and tree-crop records join
on `(t, i, plot_id)` only. 2019-20's 3B labels are copied from 3A ("long
rainy season 2018") as #2107 records for other variables.

**I22. `transformations.nb_plots` counts plot-season rows since stage 1.**
Served `plot_features` at `3052d06b9`, rows / distinct `(t, i, plot_id)`:
2008-09 6,535 / 5,215; 2010-11 7,446 / 6,076; 2012-13 9,139 / 7,474;
2014-15 7,708 / 5,656; 2019-20 2,717 / 2,305; 2020-21 8,133 / 6,560 (total
41,678 / 33,286). Distinct plots in 2019-20 and 2020-21 total 8,865, which is
development's `nb_plots` before stage 1. No other country's `plot_features`
declares a level beyond `(t, i, plot_id)` (every `data_scheme.yml` read), so
for them rows equal distinct plots. `nb_plots` has no caller in the library
or the tests (`rg`).

## §5 Reuse decision

| need | decision |
|---|---|
| modern long rows | keep `crop_production_for_wave` as is (no `tanzania.py` edit, so no oracle inverse); add `season` and `SourceMember` after it |
| original rounds, modern short rows | new module `T/_/tanzania_nps_crops.py`: one builder for 4A/4B/6A/6B with sales, taking per-round column maps; key helpers from `tanzania_nps_plots`; months masked in the module, then parsed by `tanzania._months_to_int` (D11) |
| Farm-level sales | extend `_hh_crop_sales.py` (not digest-pinned) to the original rounds and to 5B; keep its rule |
| repeated records | canonical `/row:<n>` grammar, Malawi precedent |
| `2008-15/_/crop_production.py` | new; reads every member through `wave.sources.read(..., checksum=md5)`, members pinned as in stage 1 |
| #1831 | stage-1 ruling-4 pattern, config only |

## §6 Design

### Stage-2 rulings (maintainer, 2026-12-22, relayed by the coordinator)

First batch, all four the defaults:
- **S2-Q1:** tree-crop records (6A/6B/7A/7B) carry `season` = `annual`;
  register `annual` as a canonical season value (GhanaSPS serves it).
- **S2-Q2:** yes. The 2019-20 and 2020-21 4B/5B records become `short rains`
  rows; today's rows keep their values and gain the level.
- **S2-Q3:** serve and count the 60 round 1-4 short-rains crop records with
  no short-rains plot row; `plot_features` unchanged for them.
- **S2-Q9:** drop the 925. Section 3B decides a short-rains plot in every
  wave: modern short rows 1,985 -> 1,060; the any-3B-answer reading in
  2019-20 (215 plots). A served-value change to stage-1 rows, measured in the
  PR body and CONTENTS.

Second batch:
- **S2-Q4:** mask before parsing. Tree-crop end-month 0 (rounds 1-2) and 99
  (rounds 3-4) are masked before the parser sees them; counted in the build
  report, CONTENTS and a pinned test; no date report, so strict reads pass.
- **S2-Q5:** serve neither area harvested nor planted share; #2117 is "not
  read by `crop_production`" in the #2266 draft.
- **S2-Q6:** withhold and count the 25 round-1 5B sales of the 12 households
  outside both covers, as `plot_features` does.
- **S2-Q7 (reopened):** the earlier #2201 ruling ("serve as recorded, never
  divide by 100") is second-guessed. Investigate whether round 1's 5B sale
  kilograms have a unit problem (questionnaire, labels, metrology, unit
  values against 5A and rounds 2-4, sale kg against the same record's
  harvest kg, exactly 100x or crop-specific), then put one standing-alone
  question with numbers. Nothing is built on round-1 5B kilograms until it
  is ruled.

Third batch:
- **S2-Q8:** correct crop code 212 to crop "Vanilla", group `Spices (crop)`,
  in every Tanzania wave, in stage 2's PR; measure the 13 modern rows and 2
  sale records that change `j`; PR body and CONTENTS. **Done**: 13 rows (1 in
  2019-20, 12 in 2020-21, all `reported:6A:212`), 2 with a sale (3 kg, 2 kg);
  every other row and column of `crop_production` (16,978), `plot_inputs`
  (9,815) and `community_prices` (17,699) equal; 27/559 table and 162/2,345
  wave hashes, all Tanzania; 0 `btf`, 0 `fwimp` (`tzcrop-tabs-base`,
  `tzcrop-tabs-q8`, `tzcrop-hq8`). The `(t, i, plot_id, j)` keys go 3,001 ->
  3,002 and 11,125 -> 11,133 (12 of the 13 vanilla rows shared a key with
  another row under `Other Fruits`; under `Spices (crop)` 3 share one with
  another spice of the same plot: `tzcrop-q7f`), so the GH #637 pin in
  `test_gh637_tanzania_unit_grain.py` was renewed. Commit `041951863`; tests:
  the Tanzania crop and categorical-mapping set (`suite3.sh`, 18 files) 373
  passed, 1 skipped (`tzcrop-suite3-d`; before the re-pin it failed exactly
  those two cases, `tzcrop-suite-c`).
- **S2-Q10:** `nb_plots` counts distinct `plot_id` per household and wave;
  hash probe; no other country's served value moves; fix the docstring.
  **Done**: on served `plot_features` of 23 countries, only Tanzania moves
  (4,428 of 14,974 household-waves; 40,753 -> 33,286); the other 22 equal
  household by household. A row with no plot key still counts once per row
  (own choice, so EthiopiaRHS's 18 such rows do not move). 0/559, 0/2,345,
  0/45, 0/38 hashes (`tzcrop-nbp1`-`5`, `tzcrop-hq10`). Mutants (`mut_nbp.sh`):
  rows count, keyless rows dropped, keyless rows de-duplicated: all killed
  (2, 1, 1 failed; head 2 passed). Commit `55887c4b0`; the 22-file targeted
  set with both edits applied: 1,245 passed, 21 skipped (`tzcrop-suite-c`).

S2-Q9 **done** in `bb1862bbb` (CONTENTS entry of 2026-12-22; 925 rows, every
other row equal; 27/162 hashes, Tanzania only).

### S2-Q7 evidence: round 1's short-rains sale kilograms (2026-12-22)

Native reads (`get_data_file` + `pyreadstat`, raw codes) of 4A/4B/5A/5B in
rounds 1-4 and the Extended panel. A sale: answered Yes, positive kg and
value. Its harvest: the household-crop sum of kg and value over the plots of
the same season answered harvested with positive kg. R1 short rains: 238
sales, 234 with a harvest. (CONTENTS' count of 2026-12-21 summed every plot,
236 matched, 86 above the harvest; GH #2201's 219 adds its named-crop,
completed-harvest and conflict rules, 78 above.) Scripts `q7.py`, `q7b.py`
to `q7e.py`, `q7_qx.py`; outputs `out/tzcrop-q7a` to `q7e`.

1. **Instrument.** The R1 agriculture questionnaire (WB 76, resource 11559,
   an `.xls`; read with xlrd, `python -I`): sheet "5. CROPS - HOUSEHOLD
   TOTALS", Q2 "What was the quantity sold?" with "KGs" printed under it in
   5A and 5B, buyer quantities Q5 and Q7 "KGs". 5B alone prints "CONVERT
   LOCAL UNITS INTO KILOGRAMS" under Q2. No unit code exists in 5A or 5B in
   any round; the release labels `s5bq2` "Quantity sold: KGs" (float64), as
   `s5aq2`. Harvest Q15 prints "Convert local unts to kilograms", "KGs".
2. **A record rule, tested everywhere.** Sold kg above the harvest, sold
   kg / k within the harvest, and the price at kg / k within 0.5-2x of the
   household's own harvest value per kg:

   | | R1 short | R1 long | R2-R4, Extended (8 round-seasons, 7,690 sales) |
   |---|---|---|---|
   | k = 100 | **76 of 234** | 2 of 1,526 | long 2, 2, 1, 0; short 0, 0, 0, 0 |
   | k = 10 | 1 | 3 | 0-6 |
   | k = 1000 | 0 | 0 | 0-4 |

   Sold kg above 10x the harvest: R1 short 80, R1 long 5, every other
   round-season 0-6. Divided by 100, 77 of the 80 fit the harvest, 77 price
   within 2x, 74 both. 79 of the 80 are multiples of 100 (what integer kg
   times 100 gives; not independent evidence).
3. **Prices.** Sale TSh per recorded kg, median: R1 short 200 (p25 4.6, p10
   2.2), R1 long 320, R2-R4 short 374-600. On the 76: 3.3 as recorded, 333
   after /100, against the same households' harvest value 327. By crop
   (rule rows as recorded -> /100; R1 long; other R1 short; harvest value):
   maize 2.4 -> 236; 222; 250; 250. Paddy 3.3 -> 333; 400; 400; 333. Sweet
   potato 1.7 -> 171; 143; 118; 180. Cotton 4.5 -> 445; 450; 400; 412.
   Tomato 2.3 -> 229; 300; 50; 317. 26 crop codes among the 76: not
   crop-specific.
4. **Only the sale fields.** R1 short harvest value per kg, median 300
   (maize 250), against R1 long 250 (200) and R2 short 300 (250): the
   harvest is not scaled. Storage kg (`s5bq19`) is above 10x the harvest on
   0 of 256 records.
5. **Buyer kg (not served).** Buyer kg sum to exactly 100x the total on 42 R1
   short sales, 0-1 in every other round-season; those 42 have totals that
   fit the harvest (price on the total 400, harvest value 400). Disjoint
   from the 80. On the 76 rule rows the buyer kg equal the total (76 of 76).
6. **Record-level, not a batch.** The 80 sit in 16 of the 20 regions with
   a sale, 35 of 62 districts and 42 of 89 EAs; the 76 in 15 regions and 33
   districts. Of the 44 households with two or more sales, 11 have all their
   sales above 10x, 14 some, 19 none. (An earlier draft said "18 of 20
   regions": that counted the 80 together with the 42 of item 5.)
7. **Mechanism not identified.** Integer kg times 100 and two implied
   decimals keyed without a point both fit (29,550 on a 295 kg harvest is
   295.5 kg). Grams would be 1000x (the k = 1000 rule fires 0 times); counts
   of 100 kg bags would make the number smaller, not larger.
8. **Existing screens and machinery.** Site Q's crop-sales screen (#1569,
   `quantity_audit._audit_crop_sales`, cells t x season x unit x crop) names
   0 of the 85 round-1 sales above 10x their harvest (80 short rains, 5
   long), as recorded: they set their own cell's p90. `Sale_price` has no
   lower-tail screen. Ruling A5's sale-above-harvest screen
   (`comparable_sets.py`, report-only, read path, declared per country in
   `_/comparable_sets.yml`) is not declared for Tanzania; it judges a sale on
   its own plot row and counts a Farm-level one as not judged, so declared
   for 2008-09 it would name the 69 served short-rains sales above their
   harvest that sit on a plot row and count the 16 Farm-level ones. Uganda
   2015-16's sale value (`a5aq8`, GH #829) is multiplied by 100 in the wave
   script: a whole-column defect (storage type int32 -> double, 100% of
   values), guarded by an assertion that the defect is still in the file, and
   not registered as a derivation. Tanzania's is record-level. The metrology
   service (`docs/guide/metrology.md`) is the food IU conversion;
   `harvest_kg_factors` reads `kg` as metric (factor 1, `KNOWN_METRIC`);
   #1755's screen is for a reported KgFactor in a unit that states no mass.
   None applies to a kilogram answer.
9. **Other harmonisations.** EPAR W1 (`EPAR_UW_Tanzania_NPS_W1.do:405-440`)
   sums `s5aq2` and `s5bq2` as recorded into "Kgs sold" and pools seasons
   for its crop price, weighted by kg sold, so the 76 carry 100 times their
   weight there. The WB `TZA_NPS1.do:263-282` reads 5A only.
10. **Size.** R1 short sold kg as recorded 2,663,830; the 76 rows 2,276,800
    -> 22,768; R1 short after the rule 409,798 (6.5 times less). Their value,
    TSh 7.79M of 30.38M, is the same under every option.
11. **Residuals the rule leaves.** 9 sales above the harvest outside it: two
    small excesses at normal prices (1.07x, 1.14x); 29,550 kg on a 295 kg
    harvest (/100 is 295.5, outside by 0.17%); 136x and 119x, which price
    right at /100 but exceed the harvest by 36% and 19%; four that fail the
    price at /100. 4 sales with no harvest record, three of them priced
    0.9-5 TSh/kg. 11 sales priced under TSh 30/kg are outside the rule.
12. **Served today: nothing.** `2008-15/` builds no `crop_production`; stage
    2 would serve these as new rows.
13. **Served counts under S2-Q6.** 2 of the 238 sales are of households
    outside the cover; both have no harvest record and are withheld. None of
    the 76 or of the 9 above-harvest residuals is. So 236 sales are served;
    of the 76, 61 sit on a plot row (their crop has one 4B record) and 15 on
    Farm-level rows (D5); of the 85 above the harvest, 69 and 16.

### Recorded rulings that bind

A2; stage-1 Q1 (season level; sentinel), Q4 (registered derivations), Q6
(round-3 key pairing), Q7 (spellings); review rulings 1 (union gate, source
named; modern), 2, 3 (not crop), 4 (#1831 owned leaves; "STOP if the change
moves hashes outside Tanzania"). #637 rulings (`production_obs`, Decision 5,
recorded zeros keep `u='kg'`). #1457 (Farm-level rows; R2a declined).

### Counted evidence: what the build would serve (harvest records kept)

| | 4A (long) | 4B (short) | 6A | 6B | sold records (5A/5B/7A/7B) |
|---|---|---|---|---|---|
| R1 2008-09 | 5,703 | 2,026 | 3,273 | 2,435 | 1,529 / 236 / 631 / 653 |
| R2 2010-11 | 6,001 | 1,791 | 4,796 | 3,990 | 1,800 / 444 / 746 / 767 |
| R3 2012-13 | 7,934 | 2,225 | 5,669 | 4,675 | 2,333 / 495 / 867 / 921 |
| R4 2014-15 Refresh | 5,585 | 1,287 | 3,301 | 2,487 | 1,799 / 296 / 480 / 476 |
| 2014-15 Extended | 1,562 | 326 | 1,015 | 796 | 458 / 65 / 141 / 163 |

About 66,900 harvest rows plus about 3,800 Farm-level sale rows across the
four rounds. Today 2019-20 and 2020-21 serve 3,393 + 12,676 rows plus their
Farm-level rows.

### Questions that stop the build (each stands alone)

Context shared by all ten: Tanzania `crop_production` is being extended to
the four original NPS rounds (2008-09, 2010-11, 2012-13, 2014-15 Refresh and
Extended) from the original World Bank releases, with a `season` index level
whose ruled values are `long rains` and `short rains` (sentinel
`unknown_season` elsewhere). The 2019-20 and 2020-21 waves are already served.

**S2-Q1. Which `season` value does a tree-crop record carry?** The NPS
records fruit trees (Section 6A) and other permanent crops (6B), and their
sales (7A, 7B), over the past 12 months, not over a rain season, in all six
waves. That is 32,437 harvest records in the four original rounds, plus the
6A/6B records 2019-20 and 2020-21 already serve. Options:
(a) a third value, `annual` (GhanaSPS already serves `annual` beside
`major`/`minor` for the same distinction);
(b) the sentinel `unknown_season`, which reads as "no season recorded" rather
than "a 12-month recall";
(c) `long rains`: the tree-crop intercropping question asks about "the past
long rainy season", but the quantity is a 12-month figure.
Only (c) lets a tree-crop row join a `plot_features` row on `season`; under
(a) or (b) a user joins on `(t, i, plot_id)`. Default (a).

**S2-Q2. Do 2019-20 and 2020-21 gain short-rains crop rows?** Both waves hold
a short-rains harvest section (4B) and sale section (5B) that the table does
not read today: 2019-20 290 harvest records and 45 sales, 2020-21 1,129 and
259. Every one of these harvest records sits on a plot that Section 3B took
up, so `plot_features` already serves it a short-rains row, and still would
under every option of S2-Q9 (on its any-3B-answer reading); ruling 1 of
2026-12-21 says "Each plot (or plot-crop) gets one row per season
... The 2019-20 and 2020-21 waves get the level too." Options: (a) yes, add
them as `short rains`; the rows served today keep their values and gain
the `season` level; (b) add the `season` level only, no new rows.
Default (a).

**S2-Q3. Short-rains crop records on round 1-4 plots that Section 3B says
were not cultivated in the short rains.** For rounds 1-4, `plot_features`
(PR #2245) gives a plot a short-rains row when Section 3B says it was
cultivated in the short rains, or when the plot is new in 3B. Section 4B
nevertheless lists short-rains crops on 60 plot-crop records with no such row:
58 records on 48 plots whose 3B row answers "not cultivated in the short
rains" (round 1 53 records on 45 plots, round 2 4 on 2, round 4 Refresh 1 on
1) and 2 records in round 1 on 2 plots absent from 3B that have no
`plot_features` row in either season. 23 of round 1's 55
report positive kilograms; round 2's 4 all answer that they harvested.
2019-20 and 2020-21 have none: there 4B records sit only on plots 3B took up.
This is S2-Q9's question from the other side (which instrument defines a
short-rains plot); the defaults trust 3B in both. Options: (a) serve the 60 crop records as recorded, leave
`plot_features` unchanged, and count them in the build report and CONTENTS;
(b) also add a short-rains `plot_features` row for the 48 plots, letting
4B override 3B's "not cultivated" (ruling 1's union for 2019-20 and 2020-21
combined the roster and 3B, not 4B; this would be a change to the merged
stage-1 rows, made in this stage's PR); (c)
withhold the 60 and count them. Default (a).

**S2-Q4. Tree-crop end-month codes 0 and 99.** The tree-crop `harvest_month`
is the end month of the last completed production period. Rounds 1 and 2
record 0 on 6,270 records (unlabelled; round 1's end-year field beside it is
blank, round 2's is 0, which the release labels "***Undefined Label"); rounds
3, 4 and Extended record 99 on 6,438, of which 6,320 have end year 9999 and
118 a calendar year (#2119 counts the R3 and R4 Refresh cells; Extended's are
outside its count). Most are records with no harvest, but 3,333 report
positive kilograms. Every option serves `harvest_month` as NA on these
records, serves no year, and assigns no reason. How are they reported?
(a) declared as sentinels to the build-time date parser: counted as
`sentinel` in the date report, which the library treats as a warning
category, so a `DatetimeParseWarning` on every read that includes these
rounds, and under `LSMS_DATE_STRICT=1` such reads fail;
(b) masked before parsing, as the seasonal section's unfinished-harvest 0
already is in 2019-20 and 2020-21: no date report, counted only in the build
report, CONTENTS and a pinned test; strict reads pass;
(c) left to the parser: counted `out_of_range`, with the same warning and
strict failure as (a) under a less accurate name.
Measured with a stub leaf parsing a code-99 month, both as a declared
sentinel and as out-of-range: each warns on cold and warm reads, scoped to
the round read; under strict a cold build fails (the leaf script's
`CalledProcessError`) and a warm read raises `DatetimeParseError`; strict
requests for 2019-20 or 2020-21 alone pass cold and warm. **Cost of (a) and
(c):** the default all-waves `crop_production()` under `LSMS_DATE_STRICT=1`
returns 16,978 rows today and would raise. Default (a): `sentinel` is a
warning category by design (a code in a date column is information a user
of the column needs), and Tanzania's `interview_date` already warns on every
read and fails strict for one recorded 31 February.

**S2-Q5. #2117: harvested area and planted share.** #2266 binds #2117 (crop
shares, extreme harvested areas) to `crop_production`. Today the table serves
neither: the 2019-20 and 2020-21 builds read neither the area harvested
(`ag4a_21`) nor the planted share (`ag4a_01`/`ag4a_02`). The original rounds
record both: round 1's share field mixes its codes 1/2/3 with two literal
0.25 values, and the area harvested exceeds 10 times the plot's area on 165
seasonal records. Options: (a) serve neither, and record #2117 as "not read
by `crop_production`"; (b) serve the area harvested in acres as recorded, in
all six waves, as a new column; (c) (b) plus the planted share as recorded.
Default (a).

**S2-Q6. Round-1 short-rains sales by households outside both covers.**
Round 1's short-rains sale section (5B) holds 25 sale records of 12
households that are in neither the round's panel cover nor its household
cover (#2113); they have no harvest records. CONTENTS says "Keep the rows
when attaching household covariates." The `plot_features` build (PR #2245)
withholds and counts any household outside the cover. Options: (a) withhold
and count, as `plot_features` does; (b) serve them as farm-level sale rows
under the native household key, with `v` NA. Default (a).

**S2-Q7 (reopened 2026-12-22, put back to the maintainer).** Round 1's
short-rains sale kilograms (`SEC_5B.dta` `s5bq2`): correct by 100 as a
registered derivation, withhold, or serve as recorded? Evidence: "S2-Q7
evidence" above. Options: (a) a registered derivation
`Tanzania::crop_production::r1-short-sale-kg-hundredfold` serves
`Quantity_sold` / 100 on the 76 sales the record rule names, `Derivation` on
the row, `derivation_inputs` returns the recorded kg, and a build guard (as
Uganda #829's) asserts the rule still names 76 records, so a re-release at
the right scale stops the build; the 11 served sales the rule does not reach
(9 above the harvest, 2 without one) are served as recorded and named in the
build report and CONTENTS. It reverses the #2201 note ("never divide by 100
without a documented edit or producer correction"): none was found; only the
questionnaire, the release labels and the data were read, and the mechanism
is unidentified. Assumption bases: `derived-from-data` (the factor),
`modelling-choice` (the rule's bounds). (b) `Quantity_sold` NA on the same
76, value served, counted and named; the 11 as in (a). (c) Serve as
recorded (the #2201 note); declare a Tanzania `comparable_sets.yml` set for
2008-09 so ruling A5's screen names, on every read, the 69 above-harvest
sales on a plot row (16 Farm-level ones counted, not judged); a pinned
build-report count of the 85. Recommended (a). `Value_sold` is the same
under every option. The question as first put follows.

*First form (superseded):* **S2-Q7. Form of #2201's report-only check.** CONTENTS records a rule for
round 1's short-rains sales, whose kilograms look 100 times too large: serve
as recorded, flag a sale above its harvest (and buyer kilograms at 100 times
the total) in a report-only check, never divide by 100. Options: (a) count at
build time, in the build report, CONTENTS and a test that pins the count, no
runtime warning; (b) also a warning on every read that serves 2008-09
short-rains sales, which needs new read-path code. Default (a).

**S2-Q8. Crop code 212: vanilla or "Other Fruit"?** Every NPS release that
labels code 212 calls it vanilla (rounds 1-4, Extended, 2020-21; 2019-20
labels codes by list position). The library's crop table maps 212 to crop
"Other Fruit", group `Other Fruits`. 2019-20 and 2020-21 serve 13 vanilla
harvest rows (1 + 12) and 2 sale records as `Other Fruits` today; the
original rounds add 3 harvest and 3 sale records. The table's other spices
(black pepper, ginger, cardamom, cinnamon, nutmeg, clove) are `Spices (crop)`.
Options: (a) correct the code to crop "Vanilla", group `Spices (crop)`, in
every wave; 13 served modern rows change `j`; (b) leave the table; the
original rounds' 3 vanilla records are served as `Other Fruits` too.
Default (a).

**S2-Q9. Short-rains `plot_features` rows that only the modern roster
supports.** The 2026-12-21 ruling made a 2019-20 / 2020-21 plot's short-rains
row the union of the plot roster's short-rains answer (`ag2a_05a`) and
Section 3B; the 2026-12-22 ruling kept the 925 rows only the roster supports
(197 in 2019-20, 728 in 2020-21) and asked whether the routing shows the
roster's yes is a cultivation answer. The routing is not documented in the
questionnaires, the 2019-20 Basic Information Document or the 2020-21 DDI
held. What the documents and data show:
- **Wording (both waves).** The printed questionnaires (Section 2A, column
  A) ask "DID YOU ALSO USE THIS PLOT IN THE SHORT RAINY SEASON?", and the
  same instrument's 3B counts renting out, giving out, fallow and forest as
  uses. Only the release's variable label says "cultivated".
- **One contrary answer (2020-21 only).** All 728 plots answer **No** to
  3B's gate `ag3b_00` "Was plot cultivated in short rainy season 2019 or
  2020?" (not printed on the form; its Yes set is exactly the 845 plots with
  any 3B answer, so it is the gate that opens 3B). 2019-20 has no such gate;
  the 197 plots' 3B rows are unanswered, which is absence, not a No.
- **Not independent.** Section 4B has no record on any of the 925, but 4B
  records sit only on plots 3B took up, so this follows from the routing.
What does sit on those plots is long-rains crops (225 / 686 records) and
12-month tree crops (388 / 1,040). So the roster's yes reads as "used in the
short rains", which 2020-21's 3B says was not cultivation. In rounds 1-4 a
plot already on the long-rains list gets a short-rains row only when 3B says
it was cultivated; the roster's use answer has no counterpart there.
Options: (a) keep the 925 rows, as ruled, and record in CONTENTS that they
are plots the roster says were used, with no 3B cultivation answer (2019-20)
or a 3B "not cultivated" (2020-21); (b) make the modern short row the 3B
answer alone, as rounds 1-4 do, dropping the 925 rows: modern short rows go
from 1,985 to 1,060 (2019-20 by any 3B answer, 215 plots; reading 3B's use
code "cultivated" instead gives 212, because 2 plots answer fallow and 1
other); every modern 4B record keeps its short row under the 215 reading
(not checked for the 3 plots under the 212 reading); a served-value change
made in this stage's PR; (c) (b) for 2020-21 only, where 3B answers No, and
(a) for 2019-20, where it is silent. Default (b), for one rule across all six
waves.

**S2-Q10. `transformations.nb_plots`: count plots or plot-season rows?**
It is documented as "Number of plots per household (WB `nb_plots`)" and
counts `plot_features` rows. Since `plot_features` gained a `season` level
(Tanzania only; no other country's `plot_features` has a level beyond
`(t, i, plot_id)`), it counts plot-season rows: Tanzania's total is 41,678
rows against 33,286 distinct plots. Options: (a) count distinct `plot_id`
per household and wave: Tanzania 2019-20 and 2020-21 return to their
pre-stage-1 totals (2,305 and 6,560, together 8,865), and the four original
rounds read 5,215 / 6,076 / 7,474 / 5,656; no other country moves (read
from every `data_scheme.yml` declaration, not measured); (b) keep the count
and say "plot-season rows" in the docstring. Nothing in the library or tests
calls it. (a) is a logic edit to `transformations.py`, outside Tanzania; a
hash probe is owed (expected 0 moved, since no country script imports
`nb_plots`; unmeasured). Default (a): the docstring and the WB variable
both mean plots, and (a) restores the modern waves' numbers.

### Decisions recorded with precedent (not asked)

- **D1. Season by section.** 4A and 5A `long rains`, 4B and 5B
  `short rains`, never from label text (I4, #2107). Farm-level rows take
  their sale section's season. 6A/6B/7A/7B per S2-Q1.
- **D2. `t`:** R1 2008-09, R2 2010-11, R3 2012-13, R4 Refresh and Extended
  2014-15, from one script `2008-15/_/crop_production.py` (stage-1 D2).
- **D3. Refresh vs Extended:** `SourceMember` column (stage-1 D3) on every
  row of every wave: catalogue and member of the harvest record; with an
  attached sale, both members joined by `+` (ruling 1's form).
- **D4. Repeated records (I3):** `production_obs` suffixes EVERY occurrence
  of a repeated `(household, plot, module, code)` with `/row:<n>`, `n` the
  zero-based release order within that group (`data_info.yml:45-46`; Malawi
  `_production_obs_of_sale`). Nothing is summed or dropped. The modern waves
  have no repeats, so their tokens do not move. Repeated sale records keep
  their own rows the same way.
- **D5. Sale attachment:** a sale attaches only where its code has exactly
  ONE harvest record in its own module (one plot AND one record); otherwise,
  and where it has none (I10's 11), it goes on a Farm-level row (#1457). This
  is the modern rule plus the record condition, which never binds on modern
  data. The modern `_sales_block` sums a repeated `(i, code)` sale; the
  original rounds keep the records apart instead (D4).
- **D6. Month 0 in 4A and 4B is an unfinished harvest in every round** (I5):
  masked, as the modern 4A rule does; extended to the modern 4B under
  S2-Q2 (a) (3/3 and 24/24 are unfinished). For R1 and R2 the reading rests
  on the I5 cross-tab, not on a value label. The mask lives in the new module,
  applied before it calls the digest-pinned `tanzania._months_to_int`.
- **D7. Keys:** stage-1 D4 and stage-1 Q6. The round-3 correction is registered for
  `crop_production` as `Tanzania::crop_production::y3-hhid-upd-correction`,
  same function as the `plot_features` entry. Deviation from the plan: its
  inputs callable is the crop module's own (`inputs_y3_hhid_correction`),
  because the `plot_features` one returns plot rows, which do not join to
  the served crop row (1 row: a 4A record with its 5A sale).
- **D8. `harmonize_crop`:** add 213 "Soursop" -> `Other Fruits` (88 R2
  harvest rows), 995/996/997 -> `Other Crop` (as 998, same R2 label
  "Other"). Code 102 (1 row, no label in the release) stays unmapped and is
  served `crop_102`; 85 "Lime/lemon" carries no row and is not added. Code
  212 per S2-Q8.
- **D9. Values as recorded:** the 6,000,000 kg harvest and the two 9999
  quantities (I14) are served; Site Q names what it names. Recorded 0 kg keeps
  `u='kg'`.
- **D10. #1831:** the crop entry drops `absent_alias_groups` and
  `old_answer_compiler` and pins `2008-15`, `2019-20`, `2020-21`.
  `_owned_tanzania_upd_absences` then returns the empty set and
  `_owns_tanzania_old_crop_answer` declines before reading the compiler pin
  (`country.py:8092-8096`). `country.py` is not edited; that route becomes
  dead code for this table (residual). The three #1831 crop test files are
  reworked as stage 1 reworked the `plot_features` one. **Measured with a
  stub** (`stub.py`, at `b2f6b1b8f`): with the 2008-15 leaf and the three
  pins, the old-answer gate at `country.py:9293-9295` is never consulted
  (`_owns_tanzania_old_crop_answer` not called), each folder runs as an owned
  leaf, no `make` target runs, and 2019-20 / 2020-21 serve their base rows
  (3,582 / 13,396) cold, warm and under `LSMS_DATE_STRICT=1`. Base control
  (same script, unpatched): `waves=['2008-09']` goes through the old-answer
  route (`make var/crop_production.parquet`, three gate calls) and returns
  0 rows.
- **D11. Month audit under `LSMS_DATE_STRICT`:** as built, the months go
  through `tanzania._months_to_int` with no `wave_folder`, so a round's
  report names its logical wave as its folder (b9: 28 reports, none warns,
  strict cold all-waves frame equal to the non-strict one). The direct call
  below was refused by the GH #1045 scope test; the stub measurement stands
  for the strict behaviour. Measured with the same
  stub. A 2008-15 leaf calling `parse_datetime(..., wave=<logical wave>,
  wave_folder='2008-15')` needs no edit to `datetime_parse.py` or
  `country.py`: the folder has no entry in `_INTERNAL_MONTH_OPERANDS`, so no
  receipt is required, a clean parse reports nothing, and strict cold, warm
  and single-wave reads pass. A report is attributed to its logical wave and
  replayed only to reads of that wave. A modern 4B month parse
  (`ag4b_24_2`, a column not in the 2019-20 operand list) also passes strict
  cold and warm. A warning-worthy report (code 99, as `sentinel` or
  `out_of_range`) fails a strict cold build as the leaf's
  `CalledProcessError` and a strict warm read as `DatetimeParseError`, while
  strict 2020-21-only requests pass cold and warm and a warm 2010-11-only
  read is told only about 2010-11 (`stub4`): that is S2-Q4.
- **D13. Records on plots with no `plot_features` row in any season** (the
  11 tree-crop records of I9 and S2-Q3's 2 short-rains records): served as
  recorded under their native plot key and counted in the build report and
  CONTENTS. `plot_features` is not changed for them (no 2A/2B/3A/3B row
  exists to build one from).
- **D14. Rows with no crop code are dropped and counted (I2).** One of them,
  R3 6A, carries kilograms. The canonical alternative is to serve it with
  `j = unknown_crop` (the `crop_production` sentinel for an unrecorded crop);
  not done, because the row has no crop code to put in `production_obs` and
  no sale or name to attach. Named in the build report and CONTENTS.
- **D12. Not served:** planting year (6A/6B Q3) and the production-period
  years (#2119), seed (stage 3), value of harvest, losses, storage.

### Rulings of 2026-12-22 and the stage-1 review: planned work (no question)

Status: ruling 1, F2, F4, the code-11 text in CONTENTS and the two CONTENTS
findings landed in `793012dfc`; ruling 2 became S2-Q9 (`bb1862bbb`) and F5
became S2-Q10 (measurements in CONTENTS, entry of
2026-12-22). Acquisition codes 6 and 9 are the same in all four releases
(3A and 3B). The `tanzania.py` code-11 comment is a residual: the stage-2
build does not edit `tanzania.py` (digest-pinned), so the correction is in
CONTENTS only and the comment waits for the next Tanzania edit that re-pins
the file.

The stage-1 review (dispatch `30635873`, APPROVE for `dfcf0b048`) and the
maintainer's rulings of 2026-12-22 put these into stage 2's branch and PR;
the stage-1 branch is not touched.
- **Ruling 1, Tenure.** Edit `harmonize_tenure` in `T/_/categorical_mapping.org`,
  where it is defined and the only table round 4, 2019-20 and 2020-21 read
  (`tanzania_nps_plots.py:185`, `tanzania.plot_features_for_wave`): "USED
  FREE OF CHARGE" -> `use_right`, "SHARED - OWN" -> `part_owned`, matching
  `harmonize_tenure_status` (rounds 1-3). The table's header comment is
  corrected with it. `Owned` is computed from the acquisition CODE
  (`tanzania.py:1065-1072`, codes {1, 2, 5, 9} -> True), not from the Tenure
  label, so the 30 former `sharecropped_out` rows should stay `Owned` True;
  measured, not assumed. Served Tenure counts per wave before and after go in
  the PR body; CONTENTS gets a dated entry. This moves Tanzania
  `plot_features` only.
- **Ruling 3, code 11.** The stated reason is corrected: the WB do-files code
  acquisition 11 as missing in rounds 1-4 (`TZA_NPS4.do:804`,
  `TZA_NPS4_refresh.do:922`) and as 0 "No" in 2019-20 and 2020-21
  (`TZA_NPS5.do:740`, `TZA_NPS5_refresh.do:744`); the library serves NA in
  every round by ruling. Fixed in CONTENTS (`793012dfc`); the `tanzania.py`
  comment is a residual, since stage 2 does not edit that file after all.
- **F2.** One served-count pin per round for `Irrigated`,
  `ErosionProtection`, `Fallow` and `rented_out`, with a kill table for the
  reviewer's three surviving mutants (round 2 `ag3b_14`/`ag3b_17` swapped;
  GIVEN OUT not overriding to `rented_out`; FOREST counted as `Fallow`).
- **F4.** CONTENTS: the old "plot_features (GH #167)" section (index, "2 of
  6", "deferred"); the #1831 "no producer" line; "Area (Q4)"'s "equal in
  every column" against the 136 Owned/Certificate changes.
- **F5.** S2-Q10.
- **Ruling 2.** S2-Q9; the measurement is I21. The questionnaires, the
  2019-20 BID and the 2020-21 DDI do not document the CAPI routing of 3B or
  4B, and `ag3b_00` is not printed on the 2020-21 form.
- **Before the tenure edit:** read which `ag3a_25` code carries "USED FREE OF
  CHARGE" and "SHARED - OWN" in each of R4 Refresh, Extended, 2019-20 and
  2020-21 (three codes map to `other_tenure`, and one table serves all four
  releases).

### Expected cost

New `T/_/tanzania_nps_crops.py`, `T/2008-15/_/crop_production.py`, edits to
`T/_/crop_production.py`, the two modern wave scripts, `_hh_crop_sales.py`,
`data_scheme.yml`, `categorical_mapping.org`, `derivations.yml`: every
Tanzania hash moves (as in stage 1), nothing else. `lsms_library/data_info.yml`
gains the `annual` season value, the Tanzania season note and the
`SourceMember` column (str, optional). No framework code file is edited.
Measured (final patch `s2e`, against `6b61afcb8`): 27/559 table, 162/2,345
wave, 0/45 `btf`, 1/38 `fwimp`, all Tanzania.

### Stage-2 build: verification (2026-12-22)

All on the compute node, private roots, base `6b61afcb8`; the change is the
working tree as patches `s2b` (build), `s2c`-`s2f` (tests, write-ups).
Scripts `scripts-tzcrop/b1.py`-`b9.py`, `tgt5.sh`, `suite7.sh`,
`mut_crop.sh`, `route1831c.py`, `qs.sh`; outputs `out/tzcrop-*`.

**Other tables.** `measure.py` on base and on the build (`mbase`,
`mhead`), every Tanzania table cold in its own root, compared with
`compare.py` (`out/tzcrop-cmp-tables.txt`): the 25 other tables EQUAL;
`crop_production` 16,978 -> 89,177. `farm_size`, `nb_plots`,
`fertilizer_rate` equal on every wave (`out/tzcrop-cmp-xf.json`); `yield_kg`
moves with `crop_production`.

**Other countries (`data_info.yml`).** The hash probe cannot see that file,
so `xc.py` builds `crop_production` cold for Uganda, GhanaSPS (which already
serves `annual`) and Malawi (no season level), and
`Feature('crop_production')` over the three plus Tanzania, at base and at
`8edf89b3f` (`xc-6b61`, `xc-8edf`, compared by `cmp_xc.py`): the three
Country frames are EQUAL (156,351, 25,109, 196,947 rows). In the Feature
frame the other countries' 378,407 rows are equal in every value; the new
`SourceMember` column is NA on all of them, and the assembled `season`
level's dtype is `string` (NA) where it was `str` (NaN), because Tanzania now
contributes the level. `test_feature_canonical_index.py`, which skipped in
the suites ("fewer than three crop_production caches are warm"), run against
the warm `xc-8edf` root: `fci`.

**`LSMS_BUILD_BACKEND=make`** (`mk.py`, cold, all waves): base serves 16,978
rows, head 89,177, and head's frame equals the default backend's (`b9`)
exactly (`cmp_mk.py`).

**Merge-tree** (8edf89b3f, `git merge-tree --write-tree`, mirror refs fetched
2026-12-22): clean against GitHub development `98a72e59d` (via
`dev98a7.bundle`; `gh api` gives the same SHA), against the mirror's
`origin/development` (`094e4e68c`) and every
`origin/sweep/*` branch touching Tanzania or `data_info.yml` except two.
`sweep/framework-20261220` conflicts in its own ledger and `AGENTS.md`,
already against stage 1 (`dfcf0b048`); stage 2 does not touch either.
`sweep/uganda-u15-20261220` (no PR) conflicts in
`transformations.nb_plots`: it excludes Farm-level rows, S2-Q10
(`55887c4b0`) counts distinct `plot_id`. Whichever lands second must keep
both (count distinct plots among the rows that are not Farm-level).

**Served frame.** Cold, all waves: 89,177 rows, index unique (`b1a`,
`b9`). Rows, households, sales, the S2-Q3 60, the D13 13, `v` NA and the
`/row:` counts are in CONTENTS ("crop_production: both seasons") and pinned
in `test_gh2097_tanzania_nps_crop_production.py` (`SERVED`). S2-Q2
invariance: the base frame with `season` added equals head's rows outside
4B/5B in every column (`b4`). `harvest_kg`, `yield_kg` by wave: CONTENTS.

**Months (D11).** `b9`, cold, all waves, `LSMS_DATE_STRICT=1`: 28 date
reports, none warns; the round-tripped frame equals `b1a`'s exactly, so
routing the month through `tanzania._months_to_int` moved no served value.

**#1831 on real data** (`route1831c.py`, cold, private roots): a one-wave
request held at its write while an all-waves request publishes. With the
shipped entry (`r1s`): `['2008-09']` and `['2020-21']` both leave the
six-wave file (89,177 rows) in place; each folder builds as an owned leaf,
no `make`. With the entry removed (`r1r`): the late one-wave write replaces
it (coverage `['2008-09']`, resp. `['2020-21']`) and the build goes through
`make`.

**Hashes** (`hash2.sh`, final patch `s2e` against `hb6b`, base): table 27/559,
wave 162/2,345, `btf` 0/45, `fwimp` 1/38, all Tanzania. `s2f` changes a test
file only. Rejected alternative (probe `hdp`): registering the round months
in `_INTERNAL_MONTH_OPERANDS` moves 86/559 and 389/2,345 across 29 countries
(every `interview_date`, all Tanzania, Ethiopia via `fwimp`) and `btf` for
`<all>` and `interview_date`.

**Tests at `8edf89b3f`** (`t8`, `suite7.sh`, 50 files): 2,213 passed, 24
skipped (warm-cache gates), 0 failed. The Tanzania test in
`test_quantity_screen.py` skipped there (no warm 2020-21 parquet); it ran
warm in `qs` on the same content and passed.

**Merged with GitHub development** (`f0c9ea087` + `98a72e59d`, applied as
patch `mdev98a7b`, not committed; `t9m`, `r2m`): `suite7.sh` 2,218 passed,
24 skipped, 0 failed; cold all-waves 89,177 rows; both races keep the
six-wave file, each folder an owned leaf, no `make`. No hash probe on the
merged tree.

**Merged with GitHub development `e4b80dc3b`** (2026-12-22, after #2245
landed as `0723ee08b`; merge commit `7bf0ff3ae`, no conflicts). Development
gained #2237 (`crop_disposition`, a new table Tanzania does not declare),
#2243 and stage 1 since `98a72e59d`; it touches no Tanzania file. Its
framework edits are `_cast_declared_int_levels` in `_finalize_result`
(read path), `crop_code` in `SHIPPED_FACTOR_JOIN_LEVELS`, `metrology` and
`crop_disposition.py`; `data_info.yml` merges without conflict.

- Tests (`t10`, `suite7.sh`, the same 50 files): 2,222 passed, 23
  skipped (warm-cache gates), 0 failed. The `test_quantity_screen.py`
  Tanzania test ran (its 2020-21 parquet was warm by then); it skipped in
  `t8` and `t9m`.
- `qs10` (warms Tanzania `crop_production`, 89,177 rows, then
  `test_quantity_screen.py`): 44 passed, none skipped, so the Tanzania
  pin ran warm.
- #1831 races (`r3n`, `route1831c.py shipped`): cold all-waves 89,177 rows,
  each folder an owned leaf, no `make`; `race-old` (`['2008-09']`) and
  `race-modern` (`['2020-21']`) keep the six-wave file.
- Hash probe, base development `e4b80dc3b` (`hdev`) against `7bf0ff3ae`
  (`hmrg`): 27 of 563 table and 162 of 2,365 wave hashes move, all
  Tanzania; 0 of 47 `build_transforms_fingerprint`; 1 of 38
  `framework_imports_fingerprint` (Tanzania). The same counts as `hs2e`
  against `hb6b`; development's added tables and waves do not move.
- `nb_plots` against development (`nbd` at `e4b80dc3b`, `nbm` at
  `7bf0ff3ae`, cold): 4,982 of 14,974 household-waves move, sum 41,678 ->
  33,286. That is S2-Q9 and S2-Q10 together; S2-Q10 alone moved 4,428
  (CONTENTS). By wave, old / new / moved: 2008-09 6,535 / 5,215 / 771;
  2010-11 7,446 / 6,076 / 753; 2012-13 9,139 / 7,474 / 939; 2014-15
  7,708 / 5,656 / 1,228; 2019-20 2,717 / 2,305 / 277; 2020-21 8,133 /
  6,560 / 1,014.
- Cross-country, cold, `xc.py` at `e4b80dc3b` (`xc-dev`) and at
  `7bf0ff3ae` (`xc-mrg`), `cmp_xc.py` (`cxc3`): development's #2243 and
  #2237 do not change the earlier result. Uganda 156,351, GhanaSPS 25,109
  and Malawi 196,947 rows, each frame-equal; `Feature('crop_production')`
  395,385 -> 467,584 rows, the other countries' 378,407 equal ignoring
  index dtypes, `season` dtype `str` -> `string`, `SourceMember` all NA
  outside Tanzania.
- `fci2` (`test_feature_canonical_index.py` against the warm `xc-mrg`
  root): 83 passed, 2 skipped (the `plot_labor` and `plot_inputs` gates);
  the `crop_production` case ran.
- Development's own changed test files (`devt2`: the 30 `tests/test_*.py`
  development changed between `dfcf0b048` and `e4b80dc3b`; only
  `test_a5_sale_above_harvest.py` is also in `suite7.sh`): 781 passed, 15
  skipped (`test_uganda_api_vs_replication.py`, no replication directory),
  0 failed.
- Small checks: development changes no country's `plot_features`
  declaration (`data_scheme.yml`, `data_info.yml`) since `dfcf0b048`, so
  S2-Q10's "the other 22 countries are equal" (measured at `bb1862bbb`)
  stands; no test reads the `CONTENTS.org` lines edited after `t10`.
- Merge-tree, `7bf0ff3ae` against every mirror `origin/sweep/*` branch that
  touches Tanzania, `data_info.yml`, `transformations.py` or
  `test_quantity_screen.py`: three conflict. `sweep/uganda-u15-20261220`
  conflicts in `transformations.nb_plots` because of S2-Q10 (as above).
  `sweep/agw-participation-note-20261221` (Mali `2021-22/_/mapping.py`) and
  `sweep/framework-20261220` (its ledger, `AGENTS.md`, Ethiopia
  `CONTENTS.org`) conflict with development `e4b80dc3b` itself, not with
  stage 2.

**Month masks on real data (advisor review).** Added after `8edf89b3f`:
`test_release_month_codes_are_masked_before_parsing` (each release rebuilt
from its members: the per-section masked counts of the table in CONTENTS,
no `DatetimeParseWarning`, every served month 1-12) and
`test_served_strict_warm_read_passes` (a warm read under
`LSMS_DATE_STRICT=1` equals the served frame). Head: 23 passed (`md-head`).
The month-mask mutant now fails 7 (both new tests, every wave), the rounds
3-4 code mutant 5 (rounds 3 and 4, and the strict read): `md-*`.

**Tests.** `tgt5.sh` (gh2097 crop, the three #1831 crop files, gh1287,
gh1045 parse_datetime, gh637, gh1457), `t6`: 392 passed, 2 skipped.
`suite7.sh` (50 files: suite + suite3 + Tanzania crop, leaf, category and
transform tests), `t7`: 2,213 passed, 23 skipped (warm-cache gates), 1
failed: `test_quantity_screen.py::test_tanzania_2020_21_coconut_and_timber_rows_fire`,
which runs only when the 2020-21 wave parquet is warm and pins the rows
Site Q judges at 12,676. 4B adds 2020-21's 1,129 records (13,805); the 14
offenders it names do not move. Re-pinned in `s2f`; rerun `qs`.

**Mutants** (`mut_crop.sh`, each on `s2e`, the crop test file, cold):

| mutant | result | killed by |
|---|---|---|
| none (head) | 18 passed | - |
| S2-Q7 guard removed | 1 failed | `test_round1_build_stops_unless_the_rule_names_76` |
| month mask removed | 2 failed | `test_masked_month_codes_reach_no_date_report`, `test_round3_masks_99_...` |
| rounds 3-4 tree month code 99 -> 0 | 2 failed | `test_round_columns_follow_each_release`, `test_round3_masks_99_...` |
| `/row:` suffix removed | 2 failed, 5 errors | the build raises "a native coordinate repeats"; the synthetic round fixture errors |
| sale attachment ignores repeated sales | 2 failed, 4 errors | `test_a_repeated_sale_never_attaches`; the served build stops |
| cover check removed | 3 failed | `test_a_round_serves_every_harvest_record_and_sale`, the two served pins |
| S2-Q7 price bounds removed | 2 failed, 4 errors | `test_q7_rule_names_...`; the served build stops at the guard |

### Parser token: built, then deferred (rulings of 2026-12-22)

**Deferred (maintainer, 2026-12-22, reversing the same day's "register it"
ruling):** the #2270 review (F1) measured that the gap is narrower than the
question below said. After a parser edit, `Country('Tanzania').crop_production()`
(all waves, or `waves=['2008-09']`) rebuilds the rounds 1-4 file anyway,
because the country hash folds every wave and 2019-20 and 2020-21 carry the
token. Only a direct Wave read, `Country('Tanzania')['2008-09'].crop_production()`,
serves the file the old parser built. An 87-table re-warm is not worth that;
the token waits for the next corpus-wide re-warm.

**Built and reverted.** `61959df87` (registry, three test files), `22c54dc33`
(the 4B strict-receipt test), `b72b86153` (the swept hash pin, the deferral
bound) and `259e0ffe0` (ledger only) were reverted together in `59afe1198`;
`git diff 1def960b5 59afe1198` is empty. Measured while built (the full
record is in the ledger as it stood at `259e0ffe0`, `git show 259e0ffe0:<this file>`):
87 of 563 table and 394 of 2,365 wave hashes in 29 countries against
`e4b80dc3b` (27 Tanzania + 26 Ethiopia through `fwimp` + `interview_date`
in 27 other countries + `household_roster` in Burkina Faso, Mali and Niger
+ `crop_production` in Malawi, Mali and Niger + Uganda `shocks`); `btf` 2
of 47 (`interview_date`, `<all>`); `fwimp` 2 of 38; the served frame equal
under `LSMS_DATE_STRICT=1`, cold, warm and one-wave; stage-2 list 2,223
passed; unit tier 21,415 passed, 0 failed.

**To cherry-pick at the re-warm** (code and tests only; CONTENTS and this
ledger conflict and are rewritten by hand):

```sh
git diff 1def960b5 b72b86153 -- lsms_library/datetime_parse.py \
    tests/test_gh1045_parse_datetime.py tests/test_gh1045_tanzania_harvest_month.py \
    tests/test_gh1045_tanzania_crop_make_scope.py | git apply
```

That is: the four round entries in `_INTERNAL_MONTH_OPERANDS`; the modern
`ag4b_24_2` addition (2019-20, 2020-21); the scope test's registry pin,
2008-15 script branch and modern 4B check; the swept parser-edit pin and
`assign_datetime` negative control; the empty-writer expectation (2014-15
crop moves too); the make-scope `OPERANDS`, physical-folder cases,
`test_short_rains_month_is_a_strict_receipt` and the deferral bound. To take
the rounds without `ag4b_24_2`, drop the two modern tuples' 4B entry, the
scope test's `crop_fields` 4B and modern `modern_crop_production` check, and
`test_short_rains_month_is_a_strict_receipt`, and restore `OPERANDS` to
three columns. Re-measure the hashes then: the 87 is against `e4b80dc3b`.

The question as it was put:

The modern 4A, 6A and 6B month columns are listed in
`datetime_parse._INTERNAL_MONTH_OPERANDS`, which folds a parser-version
token into their waves' hashes and makes a strict build demand a receipt.
Rounds 1-4's month columns and the modern `ag4b_24_2` are not listed: a later
edit to `datetime_parse.py` does not invalidate those cached parquets
(`parse_datetime` is in `_EXCLUDED_CALLABLES`), and a strict build demands
no receipt for them, though a warning-worthy report still fails a strict
read (D11). Options: (a) leave it, named in CONTENTS (as built); (b)
register them: 86/559 table and 389/2,345 wave hashes across 29 countries
(every country's `interview_date`, all of Tanzania, Ethiopia's 25 through
`fwimp`), `btf` for `interview_date` and `<all>` (`hdp`); (c) a
Tanzania-scoped token, which needs a framework change not designed here.
Default (a).

### #2270 review (dispatch `bac7367e`, APPROVE of `1def960b5`)

Review: `/global/scratch/users/ligon/sucoder-dispatch/bac7367e*/evidence/review.md`.
No blocking finding; 20 of 20 mutants killed; the rulings checked against
raw files.

- **F1 (text): done.** CONTENTS and the section above say that only a
  direct Wave read of rounds 1-4 is exposed and that the token is deferred.
- **F2 (disclosure): done, and re-measured** (step `tzcrop-lev`, at
  `59afe1198`, tree = `1def960b5`, cold then warm): all-waves
  `crop_production` raises `NullIndexKeyError` under `LSMS_READ_STRICT=1`
  (`v` NA on 363 rows of 2014-15) and `ClusterIdentityError` under
  `LSMS_CLUSTER_STRICT=1` (3 boundaries: 2010-11 -> 2012-13, 2012-13 ->
  2014-15, 2014-15 -> 2019-20); `waves=['2020-21']` passes both (14,594
  rows). `Feature('crop_production')(['Tanzania', 'GhanaSPS'])`: without a
  lever 89,177 + 25,109 rows; under `LSMS_CLUSTER_STRICT` GhanaSPS only
  (25,109); under `LSMS_READ_STRICT` no rows (GhanaSPS, which this PR does
  not touch, is dropped too). The review's base figure (16,978 rows served
  under both) is not re-measured. In CONTENTS ("Strict levers refuse the
  all-waves table") and the PR body.
- **F3 (note, no change):** the S2-Q7 guard compares the counts (76, 61,
  15), not the records' identities, so one corrected record plus one other
  broken one passes it. Accepted: each member's md5 is checked before the
  rule runs, so such an input cannot arrive by accident; the guard is the
  second barrier.
- **F4 (tests): done.** Two synthetic, credential-free tests in
  `tests/test_gh2097_tanzania_nps_crop_production.py`:
  `test_build_serves_short_rains_records_with_no_plot_elsewhere` (S2-Q3,
  through `build_round_crop_production` with its reads replaced: a 4B record
  on a plot no other section names is served) and
  `test_round1_named_sale_is_divided_and_keyed` (S2-Q7: with the guard set
  to the invented frames' (1, 0, 1), the named sale is served at 1/100 with
  the key, and no other row carries it). Credential-free tier as CI (no
  reader credentials visible), step `tzcrop-f4`: head 16 passed, 9
  skipped; the review's `q3_drop` mutant fails the first, its `q7_nokey`
  mutant fails the second (1 failed each). With credentials the file is 25
  passed. Both mutants passed the credential-free tier before (review
  `mut-unit.txt`).

**Verification at `e1015a2f6`** (the commit with the fixes; the next one is
this ledger only).
- `git diff 1def960b5 e1015a2f6` touches three files: this ledger,
  `Tanzania/_/CONTENTS.org` (not a build input) and
  `tests/test_gh2097_tanzania_nps_crop_production.py` (the two F4 tests and
  the `_round1_frames` helper). No library or config file.
- Hash probe at `e1015a2f6` (`hfin2`) against `1def960b5` (`hb1d`): 0 of 563
  table, 0 of 2,365 wave, 0 of 47 `btf`, 0 of 38 `fwimp`. Against
  development `e4b80dc3b`: 27 of 563 and 162 of 2,365, all Tanzania; 0 `btf`;
  1 `fwimp` (Tanzania), as the PR body's cost line says.
- Touched test files, credentialed (`tzcrop-f4fin`): the crop file and the
  three reverted token files, 127 passed, 2 skipped (cache gates). The crop
  file credential-free at the committed head and under each mutant
  (`tzcrop-f4b`): 16 passed / `q3_drop` 1 failed / `q7_nokey` 1 failed; with
  credentials 25 passed.

### #2270 review, round 2 (dispatch `286688a7`, REQUEST_CHANGES on `ce0c778d2`)

Review: `/global/scratch/users/ligon/sucoder-dispatch/286688a7*/evidence/review.md`.
It confirmed this round's claims (the revert, F1, F2, F4, the cherry-pick
command) and found one blocking issue that comes from merging development.

- **R1 (blocking, from the merge): done.** Development's
  `tests/test_gh2210_metrology_sales.py::test_every_registered_crop_sale_key_is_reviewed`
  (it arrived after `e4b80dc3b`) requires every `crop_production` key that
  touches a sale column to be classified, and S2-Q7's
  `Tanzania::crop_production::r1-short-sale-kg-hundredfold` was not.
  **Ruling (maintainer, 2026-12-22): the 76 corrected sales TRAIN the
  sale-price fit.** The key is added to `REVIEWED_OWN_SALE_KEYS` in that
  test file, with the reason in its comment: an own-record correction that
  uses only the household's own sale, harvest and sale value. The
  alternative, `SALE_DONOR_CLASSES` as `suspect-lot` in
  `metrology/_fit_sales.py`, was not taken. CONTENTS says so beside the
  S2-Q7 entry. The reviewer tested exactly this line.
- **R2 (text): done.** The parser-token entry in CONTENTS read "394 of
  2,345" wave hashes; it is 2,365. The other "2,345" totals in CONTENTS are
  against older bases and correct there.

**Verification at `f6d7a2b4d`** (`d26a90095` merges GitHub development
`dec18ef52`, without conflicts; `f6d7a2b4d` adds R1 and R2):
- Hash probe, `dec18ef52` (`hdec`) against `f6d7a2b4d` (`hm2`): 27 of 571
  table and 162 of 2,390 wave hashes, all Tanzania; 0 of 47 `btf`; 1 of 38
  `fwimp` (Tanzania). The test file is not a build input.
- The PR's ten changed test files (`test_gh2210_metrology_sales.py` among
  them), credentialed and cold (`tzcrop-pr2`): 401 passed, 1 skipped (the
  quantity screen's warm-file gate); `test_quantity_screen.py` on the warm
  Tanzania root (89,177 rows): 44 passed.
- Credential-free unit tier (`tzcrop-ut12`, no reader credentials
  visible): 21,606 passed, 6,873 skipped, 4 xfailed, 0 failed (the round-2
  review measured 21,605 passed and 1 failed, R1, on the merge without the
  classification).

## §7 #2266 status column, crop_production rows (draft, not posted)

| issue | binds | status (stage 2, design) |
|---|---|---|
| #2107 | short-rains crop and input tables | `crop_production` built: season from the section (4B, 5B short rains; 6A/6B/7A/7B `annual`, S2-Q1), never from label text; `ag3b_76` not read |
| #2113 | every plot table | `crop_production` built: rows without a crop code counted and dropped (R3 6A's one with kg named); households outside the cover withheld and counted (R1 5B: 25 records of 12 households, S2-Q6); 11 sales with no harvest row in their module on Farm-level rows |
| #2117 | `crop_production`; area rule | not read by `crop_production` (S2-Q5: neither area harvested nor planted share served) |
| #2119 | `crop_production` | built: `harvest_month` from the 6A/6B Q7 end month only, no year served; codes 0 (R1-R2) / 99 (R3-R4, Extended) masked before parsing, counted (S2-Q4), extending #2119's rule to Extended |

Not on #2266 but bound to this table by #2258: #2201 (S2-Q7 (a): 76 round-1
5B sales divided by 100, registered and guarded; the 11 the rule does not
reach served as recorded and named; CONTENTS' #2201 entry annotated).

### Stage-1 review F2: kill table (`tests/test_gh2097_tanzania_nps_plot_features.py`)

The reviewer's six mutants of `tanzania_nps_plots.py`, the same text
replacements (`scripts/mut.py` in dispatch `30635873`), each run on a cold
private root over the test file at `793012dfc`.

| mutant | at `dfcf0b048` (reviewer) | at `793012dfc` | killed by |
|---|---|---|---|
| none (head) | - | 20 passed | - |
| 1 GIVEN OUT (use 3) not overriding to `rented_out` | survived (30 passed, `t-m1`) | 2 failed | flags/`rented_out` pin (rounds 2-4 long rows: e.g. 2012-13 132 -> 54); `SERVED_TENURE` |
| 2 FOREST (use 5) read as `Fallow` | survived (30 passed, `t-m2`) | 1 failed | flags pin (`Fallow` True 524 -> 606 in 2008-09 long, 864 -> 968 in 2010-11 long, ...) |
| 4 round 2 3B `ag3b_14`/`ag3b_17` swapped | survived (20 passed, `t-m4`) | 1 failed | flags pin, one cell by a margin of one: 2010-11 short, `Irrigated` True 3 -> 4 and `ErosionProtection` True 4 -> 3 |
| 3 Extended catalogue 3455 -> 2862 | caught | 3 failed | manifest test, `SERVED`, flags pin |
| 5 round 1 GPS replaced by the estimate | caught | 9 errors (the build fails) | served fixture |
| 6 unanswered-row mask disabled | caught | 1 failed | `test_modern_short_rows_take_3b_answers_and_no_area` |

Mutant 4 is killed by a single cell by one count each way, because round 2's
short rows answer 3B for only 25 plots; the pin holds the full (True,
False, NA) triple, so any swap with unequal True counts fails. Logs:
`sue-compute/out/tzcrop-mut{head,1,2,3,4,5,6}-a/pytest.log`.

## §8 Drafts for the coordinator (not posted)

The #2201 status comment, the #2097 checklist line and the §7 #2266 status
rows go to the maintainer for approval once the PR is up (coordinator,
2026-12-22); the PR is #2270, opened at `1def960b5`.

### Draft PR body

Title: `Tanzania crop_production: both seasons, NPS rounds 1-4 (#2097 stage 2)`

> Addresses #2097, stage 2 of 4 (`crop_production`). Stage 1 (#2245,
> `plot_features`) is on `development`, and this branch merges
> `development` at `dec18ef52`, so the diff is stage 2 only. Implements the
> maintainer's rulings of 2026-12-22 on stage 2 (S2-Q1 to S2-Q10), tenure
> rulings 1 and 3, and the stage-1 review's F2 and F4. Addresses #2201
> (ruling S2-Q7 (a)).
>
> **Served values that change**
>
> | table | change | rows | ruling |
> |---|---|---|---|
> | `crop_production` | rounds 1-4 served from the original releases; a `season` level in every wave; 2019-20 and 2020-21 gain their short rains | 16,978 -> 89,177 | S2-Q1 to S2-Q6 |
> | `crop_production` | round 1's short-rains `Quantity_sold` is the recorded kilograms / 100 on the 76 records a record rule names | 76 rows (new in this PR): 2,276,800 kg recorded, 22,768 kg served | S2-Q7 (a) |
> | `crop_production` | code 212 is vanilla: `j` goes `Other Fruits` -> `Spices (crop)` | 13 rows served before (1 in 2019-20, 12 in 2020-21; 2 carry a sale, 3 kg and 2 kg) | S2-Q8 |
> | `plot_features` | `Tenure`: acquisition code 6 "used free of charge" is `use_right`, 9 "shared - own" is `part_owned`, as rounds 1-3 read the same answers | 1,368 rows: 1,338 `other_tenure` -> `use_right` (2014-15 658, 2019-20 202, 2020-21 478), 30 `sharecropped_out` -> `part_owned` (22, 4, 4); `Owned` and every other column unchanged | tenure ruling 1 |
> | `plot_features` | section 3B decides a modern short-rains plot; the roster (`ag2a_05a`) no longer adds a row | 41,678 -> 40,753: 925 short-rains rows dropped (197 in 2019-20, 728 in 2020-21), every attribute NA on all of them; every other row equal | S2-Q9 |
> | `nb_plots` | counts distinct `plot_id` per household and wave, not plot-season rows | Tanzania sum 41,678 -> 33,286; 4,982 of 14,974 household-waves move (S2-Q9 and S2-Q10 together; S2-Q10 alone, 4,428). The other 22 countries with `plot_features` are equal | S2-Q10 |
> | `Feature('crop_production')` | the assembled `season` level's dtype is `string` (NA) where it was `str` (NaN), because Tanzania now contributes the level; the other countries' 378,407 rows are equal in every value | - | follows from S2-Q1 |
>
> Tenure ruling 3 (acquisition code 11) changes no served value: CONTENTS
> now gives the right reason. The WB do-files code it missing in rounds 1-4
> and 0 "No" in 2019-20 and 2020-21; the library serves `Owned` NA in every
> round, by ruling.
>
> **The `crop_production` build**
> - Rounds 1-4 come from the original NPS agriculture releases (WB 76,
>   1050, 2252, 2862 and the Extended Panel 3455): sections 4A, 4B, 5A, 5B,
>   6A, 6B, 7A and 7B, 40 members each pinned by its md5, read by a new
>   `2008-15/_/crop_production.py` and `_/tanzania_nps_crops.py`, with
>   `plot_features`' cover rule and round-3 key pairing.
> - The `season` level comes from the section: `long rains` (4A, 5A),
>   `short rains` (4B, 5B), `annual` (6A, 6B, 7A, 7B; S2-Q1). `annual` is
>   registered in `data_info.yml`; the index is `(t, i, plot_id, j, season,
>   production_obs)`. A new optional `SourceMember` column names the
>   release member(s) of each row.
> - 2019-20 and 2020-21 (S2-Q2): every row served before is unchanged
>   apart from the new level and column, and the short rains are added
>   (4B records, 5B sales): 302 and 1,198 rows. Sales go 806 -> 851 and
>   3,065 -> 3,324; TSh 325,444,900 -> 330,031,400 and 1,355,000,320 ->
>   1,469,180,570.
> - A record the original releases repeat keeps its row, suffixed
>   `/row:<n>` (the canonical grammar; 566 rows across rounds 1-4).
> - A sale attaches to the crop's harvest record only where that record is
>   the crop's one record in its section and the sale is not repeated;
>   otherwise it is a Farm-level row, as #1457 serves the modern waves.
> - End-month codes are masked before parsing (S2-Q4): 0 in 4A and 4B (an
>   unfinished harvest) in every round; the tree crops' 0 (rounds 1-2) and
>   99 (rounds 3-4, Extended). Counted per round; no date report fires,
>   and a cold all-waves build under `LSMS_DATE_STRICT=1` passes.
> - S2-Q7 (a): the build stops unless the record rule names exactly 76
>   records (61 on a plot row, 15 Farm-level), as Uganda's #829 guard
>   does; the key is
>   `Tanzania::crop_production::r1-short-sale-kg-hundredfold`, and
>   `derivation_inputs` returns the recorded kilograms. The 11 round-1
>   short-rains sales above or without their harvest that the rule does
>   not reach are served as recorded and named in CONTENTS and the build
>   report. By ruling (2026-12-22) the 76 corrected sales train the crop
>   sale-price fit (`metrology/_fit_sales.py`): the key is in
>   `REVIEWED_OWN_SALE_KEYS` (`tests/test_gh2210_metrology_sales.py`) as an
>   own-record correction, using only the household's own sale, harvest
>   and sale value.
> - Withheld and counted: 25 round-1 5B records of 12 households outside
>   both covers (S2-Q6). Served and counted: 60 short-rains records on
>   plots with no short-rains `plot_features` row (S2-Q3), 13 records on
>   plots with no `plot_features` row at all. Dropped and counted: rows
>   with no crop code (padding; one round-3 6A row carries kilograms).
> - Not served (S2-Q5): area harvested, planted share (#2117), the
>   production-period years (#2119), harvest value, losses, storage, buyer
>   quantities.
> - `harmonize_crop` gains 213 "Soursop" and 995-997 (round-2 "Other").
> - #1831: the `crop_production` entry in `Independent Wave Leaves` pins
>   the Makefile and the three folders' scripts (`2008-15`, `2019-20`,
>   `2020-21`) by sha256 and drops `absent_alias_groups` and
>   `old_answer_compiler`. Config only; the old-answer and alias routes in
>   `country.py` are now dead code for this table (not removed).
>
> **Measured** (cold, private roots)
>
> | t | long rains | short rains | annual | of which Farm-level |
> |---|---|---|---|---|
> | 2008-09 | 6,047 | 2,078 | 5,993 | 681 |
> | 2010-11 | 6,458 | 1,920 | 9,150 | 950 |
> | 2012-13 | 8,492 | 2,368 | 10,833 | 1,190 |
> | 2014-15 (2862 + 3455) | 7,711 | 1,732 | 7,917 | 1,001 |
> | 2019-20 | 1,463 | 302 | 2,119 | 201 |
> | 2020-21 | 6,043 | 1,198 | 7,353 | 789 |
>
> - 89,177 rows; the index is unique. `v` is NA on 363 rows of the 50
>   Extended households with two origin EAs, as in `plot_features`.
> - **Strict levers now refuse the all-waves table** (as `plot_features`
>   already does): `LSMS_READ_STRICT=1` raises `NullIndexKeyError` (those
>   363 rows) and `LSMS_CLUSTER_STRICT=1` raises `ClusterIdentityError`
>   (`v` renumbered at three wave boundaries), where the 16,978-row table
>   was served under both. A `['2020-21']` request passes both, and
>   `Feature('crop_production')` drops Tanzania under either lever.
> - Sales, keyed / Farm-level: 2,368 / 681, 2,807 / 950, 3,426 / 1,190,
>   2,878 / 1,001, 650 / 201, 2,535 / 789.
> - `harvest_kg` 2019-20 1,917,600 -> 1,963,030 kg, 2020-21 24,679,822 ->
>   25,116,605; `yield_kg` medians 847 -> 875 and 1,059 -> 1,112 kg/ha.
>   A plot-crop with both an `annual` and a season's record (2 to 135 per
>   wave) is summed over `season` by `harvest_kg`, which may count one
>   harvest twice; stated in `data_info.yml` and CONTENTS.
> - Each ruling commit was measured against its parent (CONTENTS, one
>   entry each). The crop build was measured against `6b61afcb8`, which
>   already carries them: the other 25 Tanzania tables are frame-equal,
>   and `farm_size`, `nb_plots` and `fertilizer_rate` are equal.
> - Other countries (`data_info.yml` gains `annual`, a Tanzania note and
>   `SourceMember`), development `e4b80dc3b` against the earlier merge
>   with it (`7bf0ff3ae`):
>   Uganda (156,351 rows), GhanaSPS (25,109) and Malawi (196,947)
>   `crop_production` are frame-equal, and so are `Feature('crop_production')`'s
>   378,407 rows outside Tanzania apart from the `season` dtype above;
>   `SourceMember` is NA on all of them. `test_feature_canonical_index.py`
>   passes against that warm root, its `crop_production` case included.
> - Development's own changed test files (30, from stage 1 to
>   `e4b80dc3b`) pass on that merge: 781 passed, 15 skipped (Uganda
>   replication directory absent), 0 failed.
> - Under `LSMS_BUILD_BACKEND=make` the build serves the same 89,177-row
>   frame as the default backend.
> - Hashes, development `dec18ef52` against the head `f6d7a2b4d`: 27 of
>   571 table and 162 of 2,390 wave hashes move, all Tanzania; 0 of 47
>   `build_transforms_fingerprint`; 1 of 38
>   `framework_imports_fingerprint` (Tanzania).
> - #1831 on real data, merge with `e4b80dc3b`: a `['2008-09']` or `['2020-21']`
>   request held at its write while an all-waves request publishes leaves
>   the six-wave file (89,177 rows) in place; each folder builds as an
>   owned leaf and no `make` runs. With the entry removed (measured before
>   the merge), the same races narrow the file to one wave.
> - Tests on the head `f6d7a2b4d` (merged with `dec18ef52`): the PR's ten
>   changed test files, credentialed and cold, 401 passed, 1 skipped (a
>   warm-cache gate), and `test_quantity_screen.py` on a warm Tanzania root,
>   44 passed; the credential-free unit tier (`tests/`, as CI runs it),
>   21,606 passed, 6,873 skipped, 4 xfailed, 0 failed. Development's
>   `test_every_registered_crop_sale_key_is_reviewed` passes with the S2-Q7
>   key classified (above).
> - Tests on the merge with `e4b80dc3b` (`7bf0ff3ae`), credentialed and cold: 50 files
>   (Tanzania crop, plot, leaf, category, datetime and transform tests),
>   2,222 passed, 23 skipped (warm-cache gates), 0 failed.
>   `test_quantity_screen.py`'s Tanzania pin moves with 4B (Site Q judges
>   1,129 more 2020-21 rows; its 14 offenders do not move); it ran warm
>   and passed. Seven build mutants (S2-Q7 guard, month
>   mask, rounds 3-4 tree-crop code, `/row:` suffix, repeated-sale
>   attachment, cover check, S2-Q7 price bounds) are each killed by a unit
>   test; the two month mutants are also killed on real data (the masked
>   counts of each release, and a warm read under `LSMS_DATE_STRICT=1`).
>   Two behaviours the review found pinned only by credentialed tests now
>   have credential-free tests, each killing its mutant there: serving a
>   short-rains record whose plot no other section names (S2-Q3), and the
>   S2-Q7 key on the divided sale.
>
> **Conflict to expect:** `sweep/uganda-u15-20261220` (no PR yet) also
> edits `transformations.nb_plots`: it excludes Farm-level rows, while
> S2-Q10 counts distinct `plot_id`. Whichever lands second must keep both
> (count distinct plots among the rows that are not Farm-level).
>
> **Parser-version token for rounds 1-4: deferred by ruling** (maintainer,
> 2026-12-22). The original rounds' month columns and the modern
> `ag4b_24_2` carry no parser-version token and no strict receipt. Only a
> direct Wave read of rounds 1-4 is exposed: a `Country` read rebuilds
> their file after a parser edit, because the country hash folds every wave.
> Registering them was built on this branch and reverted (`61959df87` to
> `b72b86153`, reverted in `59afe1198`; it would move 87 table and 394 wave
> hashes in 29 countries); it waits for the next corpus-wide re-warm, and
> the ledger names what to cherry-pick. Named in CONTENTS.
>
> **Residuals** (in CONTENTS): the `tanzania.py` comment on acquisition
> code 11 (the file is digest-pinned and not edited); the dead #1831 routes
> in `country.py`; 2019-20's 4B gate label copied from the long rains;
> `make matrix` and the Feature audit harness were not rerun.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)

### Draft: #2201 status comment (unposted)

> Maintainer ruling S2-Q7 (a), 2026-12-22, reverses the "never divide by
> 100" note in `Tanzania/_/CONTENTS.org` for 76 records. The stage-2
> `crop_production` PR for #2097 (PR #2270) serves round 1's short-rains
> (5B) sold kilograms divided by 100 on those 76 records only, keyed
> `Tanzania::crop_production::r1-short-sale-kg-hundredfold`;
> `derivation_inputs` returns the recorded kilograms.
>
> Why a record rule and not a rescaling: a 5B sale is named where its sold
> kilograms exceed the household's harvest of the crop that season, the
> kilograms / 100 do not, and the price at that scale is within 0.5-2 times
> the household's own harvest value per kilogram. It names 76 of round 1's
> 234 short-rains sales with a harvest, and at most 2 in any other
> round-season (7,690 sales in rounds 2-4 and the Extended panel). With 10
> in place of 100 it names 1, with 1,000 none. After the division the 76
> price as round 1's long rains do, crop by crop (paddy 333 TSh/kg against
> 400, cotton 445 against 450, maize 236 against 222), and the harvest
> values themselves are not scaled. The questionnaire prints "KGs" under
> 5B Q2 and no unit code exists, so the mechanism is not identified.
>
> The build stops unless the rule names exactly these 76 (61 on a plot
> row, 15 Farm-level), so a corrected re-release cannot be divided twice.
> The 11 served short-rains sales above or without their harvest that the
> rule does not reach are served as recorded and named in CONTENTS and the
> build report. Buyer kilograms (`s5bq5`, `s5bq7`) are not served; the 42
> sales whose buyer kilograms are 100 times their total are untouched.
>
> Ships with PR #2270; whether that closes this issue is left to the
> coordinator. CONTENTS:
> "crop_production: both seasons, NPS rounds 1-4 (GH #2097)" and the
> dated note on the #2201 entry.
>
> -- Sue (Claude Opus 5.5)

### Draft: #2097 checklist line (replaces the `crop_production` item)

> - [x] `crop_production`: PR #2270 (`sweep/tanzania-nps-crop-20261222`).
>   Season level (`long rains` / `short rains` / `annual`), the modern
>   short rains, every release record kept (`/row:<n>` for repeats),
>   month codes masked, round 1's 76 short-rains sales divided by 100
>   (S2-Q7 (a)), and #1831's protection with all three folders as owned
>   leaves. Also in that PR: tenure ruling 1, S2-Q8, S2-Q9, S2-Q10.
> - [ ] `plot_inputs`, then `plot_labor`, one PR each.

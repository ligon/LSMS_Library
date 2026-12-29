# Prior-Art Ledger — sweep/ehcvm-purchases-20261223 (issues 2299, 2214 first part)

Sue (EHCVM purchases owner).  Branch `sweep/ehcvm-purchases-20261223` from GitHub
development `23ac02291` (#2260 merged as `1cd86a4d9`).  Coordinator order, 2026-12-23:
one PR for #2299 and the first part of #2214, so Mali rebuilds once.

**Search tier used:** ripgrep+git floor (GitNexus not available on this node; substitutes
per CLAUDE.md "Code intelligence").

## §1 Task, restated

A. **#2299**: Mali `plot_inputs.Unit_purchased` in every wave, through Mali's own `u`
categorical table (`Mali/_/categorical_mapping.org`, keyed `Code`).  2017-18: serve
`s7bq09b` (read and dropped today) on the s7b Farm-level rows, NA where a pair's amount
lines disagree (2014-15's rule).  2018-19 / 2021-22: map the raw `s16bq09b` labels.
2014-15 must not change.

B. **#2214, first part**: serve `s16bq09c` as `Value_purchased` on the s16b household
(`plot_id='Farm-level'`) rows of Mali 2018-19 / 2021-22 and Burkina Faso 2018-19 /
2021-22, on #2260's terms (Niger, ruling U11): once per household payment, as recorded,
monetary, missing distinct from zero, admits no row.

## §2 Existing machinery

| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| `mali._unit_labels` | `Mali/_/mali.py` | `Code` -> `Preferred Label` through Mali's `u` table; unmapped -> NA | reuse (2014-15 already does) |
| `mali.ehcvm_unit_labels` / `_label_or_refuse` | `Mali/_/mali.py` | same, refusing a recorded label the table lacks | reuse for s16b |
| 2014-15 `_pair_unit` rule | `Mali/2014-15/_/plot_inputs.py` | the one unit every amount line of a pair gives, else NA; attached to Farm-level rows after the finalizer | copy to 2017-18 |
| `s16b_header_adapter.s16b_rows_for_wave` / `s16b_plot_inputs_for_wave` | `Mali/_/s16b_header_adapter.py` | pure Mali s16b projection (q02=1, Farm-level) | extend: `Value_purchased` alias |
| `s16b_2021.adapt_s16b_2021` | `Burkina_Faso/_/s16b_2021.py` | pure BF 2021-22 Panel s16b projection; keeps raw `s16bq09c` | extend: `Value_purchased` |
| BF 2018-19 `_finish_plot_inputs` | `Burkina_Faso/2018-19/_/plot_inputs.py` | keep-list tail | extend |
| Niger s16b `Value_purchased` | `Niger/20{18-19,21-22}/_/plot_inputs.py` | the U11 pattern | the model |
| `tests/test_gh2214_value_purchased.py` | tests | config + oracle for U11 cells | extend to the new cells |

## §3 Definitions in force

- Farm-level design and the "did not buy" rule: `Mali/_/CONTENTS.org`, 2026-12-21 (P8) and
  2026-12-22 (ruling (c)) entries; `Niger/_/CONTENTS.org` 2026-12-21 (U11).
- `Value_purchased`: `lsms_library/data_info.yml` (plot_inputs, optional float);
  monetary via `currency._DEFAULT_MONETARY['plot_inputs']`.
- Missing-value codes: tier B in `countries/{C}/_/missing_codes.yml` with evidence
  (CLAUDE.md "Missing-value codes").

## §4 Idiosyncrasies that bear on this (named, from CONTENTS.org and the files)

1. **EHCVM s16b is household x input grain with no parcel**, so each applied s16b line
   already IS its Farm-level row (`Burkina_Faso/_/CONTENTS.org` "plot_inputs retains native
   input-slot identities (GH #1123)"; `Mali/_/CONTENTS.org` "own s16b input wiring
   (GH #1483)").  Serving `s16bq09c` on that row serves each payment once with no
   aggregation; unlike 2014-15 / 2017-18 no pair sum is needed.
2. **Burkina Faso 2021-22 `plot_inputs` is Panel only, by ruling.**  R34 decision 4e
   (`Burkina_Faso/_/CONTENTS.org`, "R34: the 6277 cross-section in seven more tables;
   three agricultural tables stop", item (e)): "plot_inputs: STOPPED, panel only ... the
   cross-section's s16b (157,872 rows, 7,176 households) is held and unread."  The adapter
   refuses any source path but `Data/Panel/` (`s16b_2021.build_s16b_candidate`).
3. **Mali 2017-18 s7b pools several input types on one served `input`**
   (`_s7b_type`: the two Complexes, PNT, KCL, Nieleni and "Autres" are all
   `other_inorganic`), so a pair can carry several amount lines; 5 of them disagree on
   unit (Mali CONTENTS "the s7b purchase on its own Farm-level row", residuals).
4. **The two 2021-22 Burkina components ask 16B.09 differently**: Panel q09a "Quelles sont la
   quantité et la valeur totale ..." / q09c "16B.09c. Montant"; Cross_Section q09a "Quelle
   est la quantité ... achetée?" / q09c "Quelle est la valeur totale ... achetée?".
5. **Mali's `u` is keyed `Code` and does not inherit the global `u` table** (CLAUDE.md
   #832: keys differ, so the country table is served wholesale).

## §5 Facts measured before building (steps `ep-facts2`, `ep-facts3`, `ep-docs1..3`; base `23ac02291`)

Read with `get_dataframe` (decoded) and `missing_codes=False` (native); header labels with
pyreadstat metadata on the `get_data_file` path; forms fetched with `get_data_file`.

**Mali 2017-18 s7b** (`eaci17_s07bp2.dta`, 77,831 lines).  `s7bq09b` is CODED, value labels
{1 Gramme, 2 Kilogramme, 3 Tonne, 4 Litre, 5 Sac, 6 Sachet, 7 Charette asine, 8 Charette
bovine, 9 Bidon, 10 Boîte, 11 Autre}, exactly the printed 7B.09 card
(`2017-18/Documentation/eaci17_p2_french.pdf` p.14: "Quelles sont la quantité et la valeur
totale de [INTRANT] achetées?", QUANTITÉ / UNITÉ / MONTANT FCFA).  No missing-value code
on the card; no code-shaped quantity or value; native = decoded.  Every amount line has a
unit and every unit an amount (0 and 0).  All 11 labels have a row in Mali's `u` table
(Kilogramme -> Kg, Charette asine/bovine -> Cart (donkey)/(ox), Boîte -> Boite, the rest
as they are).  Pairs `(i, input)`: 54,708, of which 4,779 have more than one line (6 lines
per household for `other_inorganic`, which pools six types); 5,061 pairs carry an amount,
193 of them on more than one line, 188 of those agreeing on the unit and **5 not** (all
`other_inorganic`: a Complexe céréale in Kilogramme beside a Complexe coton in Sac, 4
households; Charette asine beside Sac, 1).  Under 2014-15's rule those 5 get NA.

**EHCVM s16b, applied lines (`s16bq02` = 1), `s16bq09c`.**

| file | applied lines | households | 16B.08 Oui | value on Oui | value on Non | sum (CFA) | max | code-shaped |
|---|---|---|---|---|---|---|---|---|
| Mali 2018-19 | 12,507 | 3,054 | 5,366 | 5,362 (4 NA) | 0 | 334,003,785 | 10,334,000 | none |
| Mali 2021-22 | 12,416 | 2,812 | 4,790 | 4,790 | **11** | 315,575,332 | 4,261,920 | none |
| BF 2018-19 | 22,877 | 4,509 | 7,689 | 7,689 | 0 | 336,932,360 | 1,875,000 | none |
| BF 2021-22 Panel | 12,223 | 2,095 | 5,003 | 5,003 | 0 | 219,507,720 | 5,400,000 | none |
| BF 2021-22 Cross_Section (unread) | 24,670 | 4,332 | 10,069 | 10,068 | 0 | 450,324,221 | 4,228,000 | **9,999 x4** |

- No zero `s16bq09c` anywhere; no value off the applied lines; `get_dataframe` decodes nothing
  in `s16bq09a` / `s16bq09c` of any file (no tier-A label, no tier-B decision).
- Mali 2018-19: 7 odd Oui lines (3 quantity without value, 3 value without quantity, 1 neither).
- Mali 2021-22: 11 lines answer 16B.08 **Non** and record a value (no quantity, no unit), 7
  households, 946,580 CFA (largest 337,500).  Precedent: BF 2014's 5 amounts after a "Non"
  (GH #2006, `Burkina_Faso/_/CONTENTS.org`): "keep as recorded, flag ... never read Non as a
  known zero".
- BF Cross_Section 9,999s: 2 L of pesticide; one 25 kg sack of urea (twice) and one of NPK
  -- each a plausible price for what was bought (urea ~400 CFA/kg), so NOT clear-cut codes.
  Also `s16bq09a` 99 kg twice (with 29,700 and 37,200 CFA: plausible) and `s16bq03a` 9,999 x11.
- Header wording (Stata labels): Mali 2018-19 / BF 2018-19 q09a "16B.09a. Quelles sont la
  quantité et la valeur totale de [INTRANT] achetées?", q09c "16B.09c. Montant (CFA)";
  Mali 2021-22 and BF Cross_Section q09a "Quelle est la quantité [INTRANT] achetée?", q09c
  "16B.09c. Quelle est la valeur totale [INTRANT] achetée?"; BF Panel q09a as 2018 with
  `%rostertitle%`, q09c "16B.09c. Montant".
- Printed forms: Mali 2018-19 (both vagues, `.xls`), BF 2018-19 (both), Mali 2021-22 p.85
  and BF 2021-22 p.83 (both vagues): 16B.09 "Quelles sont la quantité et la valeur totale de
  [INTRANT] achetées?", columns QUANTITÉ / UNITÉ / MONTANT (F CFA), unit card 01 Gramme, 02
  Kilogramme, 03 Tonne, 04 Litre, **05 Charretée** (Mali; BF 2018-19 prints "Charrette" at
  16B.09 and "Charrettée" at 16B.07).  The released Mali files label code 5 **Charrette**.
  The 2021-22 BF files carry a 22-code card the printed export does not (known, GH #1751).

**Five-franc grid (the #2054 test), `s16bq09c` on applied lines (step `ep-f4`).**  Off the
grid: Mali 2018-19 0 of 5,362; Mali 2021-22 1 of 4,801 (a value of 2 CFA); BF 2018-19 0 of
7,689; BF Panel 0 of 5,003; **BF Cross_Section 4 of 10,068, and those 4 are exactly the four
9,999s**.  One household records 10,000 CFA for 10 units of one input and 9,999 for one
sack each of urea and NPK; another also carries `s16bq03a` 9,999 on another line.  The
cross-section file has 11 `s16bq03a` 9,999s (two households carry two each).

**Served cart spellings today (cold base `23ac02291`, step `ep-base-mali`/`-bfa`).**  Mali
`plot_inputs`: `u` "Charrette" 2,550 rows (2018-19) and 2,108 (2021-22), read-time mapping
passing it through; `Unit_purchased` "Charrette" 78 / 29 (raw); `Unit_received_as_gift`
"Charrette" 261 / 109 (raw); `Unit_purchased` "Charretée" 115 (2014-15, through the table).
`crop_production` `u` and `Unit_sold` serve "Charretée" in 2014-15 and 2017-18 only.  BF
serves "Charrettée" (2018-19 `u`, 3,889) beside "Charrette" (2018-19 `Unit_purchased` 132,
`Unit_received_as_gift` 397); outside #2299's scope.

**Head with the unblocked parts applied (step `ep-head1`, patch `ep1`).**  Unit tier of the
touched adapters 164 passed.  Mali 2017-18: 5,061 Farm-level rows with a quantity bought,
5,056 with a unit, 5 NA (all `Other inorganic`); units Sac 2,985, Litre 809, Bidon 567, Kg
357, Sachet 243, Boite 36, Cart (donkey) 35, Tonne 8, Cart (ox) 7, Gramme 7, Autre 2.
`Value_purchased` served = recorded, on Farm-level rows only: Mali 2018-19 5,362 /
334,003,785; Mali 2021-22 4,801 / 315,575,332 (4,790 + the 11 "Non" lines); BF 2018-19 7,689
/ 336,932,360; BF Panel 5,003 / 219,507,720; no zero.

**Mali `s16bq09b` labels against Mali's `u` table**: Gramme, Kilogramme (-> Kg), Tonne, Litre
have rows; **Charrette has none** (2018-19: 78 amount lines; 2021-22: 29).  The applied `u`
(`s16bq03b`, same card) is mapped at read time and passes Charrette through unchanged today.

## §6 Open questions for the coordinator

Q1 (#2299, a unit judgement; blocks only the s16b unit mapping).  Mali `s16bq09b` code 5 is labelled "Charrette" in both
released files and printed "05=Charretée" on all four Mali forms.  Proposal: add
`Charrette | Charretée` to Mali's `u` table (the 2014-15 harvest/purchase unit already
there).  Consequence: the read-time `u` of the applied lines recorded in code 5 moves from
"Charrette" to "Charretée" too (count to be measured), which is the point of #2299 (one
spelling for purchase and application), but it moves the `u` INDEX level of 2,550 + 2,108
rows and, through the read-time mapping, the 261 + 109 `Unit_received_as_gift` cells too
unless that column stays raw.  Alternatives: an identity row (`Charrette | Charrette`, no
served change in `u`), or no row (serve Charrette raw in Unit_purchased, breaking Mali's
refuse-unmapped rule).  Q1b: should `Unit_received_as_gift` (same card, same raw labels) go
through the table in the same commit?

Q2 (#2214 scope; blocks only the cross-section).  The order says "Cover both"; R34
decision 4e (`Burkina_Faso/_/CONTENTS.org`) stopped BF 2021-22 `plot_inputs` at the Panel
("the cross-section's s16b ... is held and unread").  Is the order meant to override 4e?
Wording and codes are already checked for both components (§5).  Serving the cross-section
would add 24,670 applied lines from 4,332 households (`CS_` ids) as Farm-level rows -- every
`plot_inputs` column, not only Value_purchased -- with its own s16b adapter path (the Panel
adapter refuses any other source), the s16a parcel side staying Panel only unless also
ordered, and the four 9,999 decisions (Q2b).  Otherwise the cross-section goes into the
narrowed #2214 text.

Q2b (only if Q2 = serve).  Cross-section `s16bq09c` 9,999 x4: each a plausible price for
what was bought (one 25 kg sack of urea, 2 L pesticide), but they are the only values off the
five-franc grid among 10,068, and one household records 10,000 CFA for a different line.
Tier-B decode as missing in `missing_codes.yml`, or serve as recorded?

Q3 (#2214).  Mali 2021-22's 11 "Non"-with-value lines: serve as recorded beside
`Purchased` False (the #2006 rule: keep, never read Non as zero; documented in CONTENTS), or
withhold?  Built as recorded (they are in the head totals above); flipping is one line.
Related, not asked: Mali 2021-22's one 2 CFA value is the only other off-grid amount.

**Answers (coordinator, 2026-12-23, after the cart-label census).**
- Q1 / Q1b: "Charretée everywhere" (maintainer).  Add `Charrette | Charretée`; Unit_purchased,
  Unit_received_as_gift and the applied u all go through the table in this PR; check every
  other Mali table; list the row-key change in the PR body and CONTENTS; no two rows on one
  key; quantities and row counts unchanged.
- Q2: stay Panel only; decision 4e stands.  The cross-section (second #1696 receipt member,
  its own adapter path, the four 9,999s = Q2b) goes into #2214's narrowed text; Burkina's
  CONTENTS says Value_purchased covers the Panel only.
- Q3: serve as recorded beside Purchased False (the #2006 rule); say so in Mali CONTENTS
  with counts, and mention the 2 CFA value as recorded.
- Merge development (29b828c5a or later) first; merge-tree against
  sweep/market-prices-mali-20261223 (PR #2319, 8a2c81291), sweep/infant-ages-20261223 and
  sweep/missing-code-followup-20261222 (final at b5dd306b0).

## §7 What was built

- Development `29b828c5a` merged in; none of its 18 commits touches Mali or Burkina.
- #2299: Mali u table row `Charrette | Charretée` (2018-19, 2021-22 columns marked);
  `mali.ehcvm_acquisition_units` maps Unit_purchased and Unit_received_as_gift through the
  table at build time, refusing a label with no row; both EHCVM wave scripts call it between
  the s16b adapter and the parcel combiner.  The applied u keeps its read-time mapping.
  Mali 2017-18 serves s7bq09b as Unit_purchased by 2014-15's rule (`_pair_unit`), on the
  Farm-level rows only, attached after the finalizer and the tonne-code rules.
- #2214: Mali's s16b adapter aliases s16bq09c as Value_purchased (the raw column stays in the
  review operand); Burkina 2018-19 serves it in `_finish_plot_inputs`; Burkina's 2021-22
  Panel adapter serves it with `_amount` (refuses a non-numeric amount).  Burkina declares
  Value_purchased optional float; Mali's scheme comments name the s16b source.
- Tests: `tests/test_gh2299_mali_purchase_units.py` (new: table, helper, script order,
  oracle); `test_gh2214_value_purchased.py` extended to Mali 2018-19 / 2021-22 and Burkina
  2018-19 / 2021-22 Panel (no-zero and once-per-slot tests added); the 2017-18 unit oracle
  in `test_gh2214_mali_farm_level_purchase.py`; adapter, writer and fixture pins updated
  (`test_mali_1483_*`, `test_gh1696_mali_s16a_2021`, four Burkina files).

## §8 Measured: base `29b828c5a` against the code at head (cold, private roots)

Every Mali and Burkina table built cold, base on n0175 (`ep-full-base`) and head code
(`ep-full-head`, development + `ep4.patch`, the code now committed) on n0092; compared by
`scripts-agwem/ep_cmp.py` (`ep-cmp1`).  Data roots ~1 GB each, removed at step end.

**Every table but `plot_inputs` is frame-equal**, in both countries (25 Mali tables, 26
Burkina tables).

**Mali `plot_inputs`, per wave (base -> head)**

| wave | rows | Farm-level | Quantity n / sum | Quantity_purchased n / sum | Purchased T/F | Value_purchased n / sum (CFA) | Unit_purchased n |
|---|---|---|---|---|---|---|---|
| 2014-15 | 54,738 = | 3,237 = | 32,810 / 2,148,852 = | 1,611 / 324,610.5 = | 2,046 / 5,191 = | 1,581 / 72,570,213 = | 1,574 = |
| 2017-18 | 139,760 = | 11,447 = | 80,401 / 1,895,641 = | 5,061 / 109,720 = | 8,690 / 37,959 = | 7,958 / 294,277,530 = | 0 -> 5,056 |
| 2018-19 | 59,608 = | 12,507 = | 37,636 / 1,933,849 = | 5,362 / 1,093,530.4 = | 5,366 / 7,141 = | 0 -> 5,362 / 334,003,785 | 5,366 = |
| 2021-22 | 55,211 = | 12,416 = | 35,285 / 1,775,512 = | 4,790 / 983,460.45 = | 4,790 / 7,626 = | 0 -> 4,801 / 315,575,332 | 4,790 = |

Gifts unchanged: Quantity_received_as_gift 555 / 146,795.77 (2018-19), 245 / 20,613.75
(2021-22).  Applied (True) 4,619 / 11,329 / 20,558 / 19,560 unchanged.

- **Row-key change (#2299, "Charretée everywhere")**: `u` Charrette -> Charretée on 2,550
  rows (2018-19) and 2,108 (2021-22); no other `u` value moves.  After applying that move to
  base, base and head have the SAME key set (54,738 / 139,760 / 59,608 / 55,211), and head's
  index is unique in every wave: no two rows land on one key.
- `Unit_purchased`: 2017-18 NA -> unit on 5,056 rows (Sac 2,985, Litre 809, Bidon 567, Kg 357,
  Sachet 243, Boite 36, Cart (donkey) 35, Tonne 8, Cart (ox) 7, Gramme 7, Autre 2; 5 NA);
  2018-19 Kilogramme -> Kg 3,704, Charrette -> Charretée 78; 2021-22 Kilogramme -> Kg 3,117,
  Charrette -> Charretée 29.  Litre / Gramme / Tonne unchanged.
- `Unit_received_as_gift`: 2018-19 Kilogramme -> Kg 263, Charrette -> Charretée 261; 2021-22
  115 and 109.
- `Value_purchased`: new on exactly 5,362 (2018-19) and 4,801 (2021-22) Farm-level rows; no
  other column moves.  2021-22's 4,801 = 4,790 Oui + 11 Non lines (7 households, CFA 946,580,
  one household four lines and CFA 779,080, one two lines, five one each; no quantity, no
  unit), served beside Purchased False (ruling Q3).  The 2 CFA amount: Urea, 429 Tonne bought,
  1,000 Tonne used.  2018-19's 4 Oui lines with no amount: NPK, DAP and two Seed.

**Burkina Faso `plot_inputs`** (base -> head: one new column, Value_purchased)

| wave | rows | Farm-level | Quantity n / sum | Quantity_purchased n / sum | Purchased T/F | Value_purchased n / sum (CFA) |
|---|---|---|---|---|---|---|
| 2018-19 | 99,219 = | 22,877 = | 61,918 / 1,865,597.8 = | 7,689 / 1,014,466.13 = | 7,689 / 15,188 = | new: 7,689 / 336,932,360 |
| 2021-22 (Panel) | 61,837 = | 12,223 = | 39,784 / 527,840.15 = | 5,003 / 249,617.19 = | 5,003 / 7,220 = | new: 5,003 / 219,507,720 |

Gifts unchanged (801 / 22,036.45; 276 / 2,607.80).  Same key sets, unique indexes.

**`Feature('plot_inputs')(['Mali', 'Burkina_Faso'])`**: 470,373 x 28 both sides, the same
columns (Value_purchased was already a column, from Niger/Mali EAC-I); per-country per-wave
totals equal the Country frames above (Mali 309,317 rows, Burkina 161,056, unique).

**Site Q (`plot_inputs`)**: every report base == head (Mali Quantity 2014-15 53 rows,
2018-19 3; Burkina Quantity 4 / 3, Quantity_purchased 1 / 2), plus ONE new report: Mali
2017-18 Quantity_purchased, 4 rows, now judged because a unit is served (rung
`t,Unit_purchased,input,j`): DAP 6,000 Sac (400x p90), Herbicide 4,000 Litre (200x),
Herbicide 4,000 Sachet (333x), Fungicide 1,075 Sachet (215x).  The units are right; the
quantity box holds something else (review 8ea10b90 F3, re-read from `eaci17_s07bp2.dta` in
step `ep-siteq4`): the herbicide litres are 4,000 bought for CFA 8,000 with 2 L used, the
cell's median price being 4,000 per litre (a price); the herbicide sachets 4,000 for CFA
4,000 with 3 used, and the fungicide sachets 1,075 for CFA 1,075 with 1,075 used (the amount
paid); the DAP 6,000 sacks for CFA 11,000, about one sack's price (median 11,500), with 30 kg
used (a slip of another kind).  Nothing changed; under
`LSMS_QUANTITY_STRICT=1` Mali 2017-18 plot_inputs now raises.

**Other Mali tables and Charrette**: base census (§5) found Charrette only in plot_inputs;
crop_production `u` / `Unit_sold` already read Charretée.  Head: all other tables frame-equal.
#2319's market_prices (not on this branch) takes `u` from s07b food codes and the price file's
own list (Gramme, Service, Flacon, Unite, Metre); by reading its diff no cart label reaches
it (not built).

**Mutants** (development + `ep5.patch` + the mutant; focused tests with oracles; each must
fail):

| mutant | what it breaks | result |
|---|---|---|
| mali_novalue | drop the s16bq09c alias | killed: 5 failed (adapter frame x2, oracle totals x2, once-per-slot) |
| mali_nomap | skip `ehcvm_acquisition_units` | killed: 5 failed |
| mali_norow | remove the Charrette u row | killed: 9 failed, 14 errors (table, helper, oracle) |
| mali_firstunit | 2017-18 takes the first line's unit, not NA on disagreement | killed: 1 failed (the agreement oracle) |
| bf18_zero | Burkina 2018-19 fills missing amount with 0 | killed: 5 failed (gh1188 x2, oracle totals, no-zero, once-per-slot) |
| bf21_q09a | Burkina 2021 reads s16bq09a as the amount | killed: 3 failed (adapter frame, refusal, oracle total) |

"terminate called without an active exception": 0 in every step so far (ep-full-base,
ep-full-head, ep-cmp1, ep-tests3, ep-t2299b, six mutants).

## §9 Draft: #2214's narrowed text (for the coordinator to post)

> **Resolved so far.** `plot_inputs.Value_purchased` serves the amount paid, once per household
> payment, on its `Farm-level` row:
> - PR #2260 (`1cd86a4d9`): Niger 2018-19 and 2021-22; Mali 2014-15 and 2017-18.
> - PR #NNNN (`sweep/ehcvm-purchases-20261223`): `s16bq09c` in Mali 2018-19 and 2021-22,
>   Burkina Faso 2018-19, and the Burkina Faso 2021-22 **Panel**.
>
> ## Remaining
> Serve `s16bq09c` as `Value_purchased` on the same terms (served once, as recorded, a missing
> report kept distinct from a zero) in:
> - **Burkina Faso 2021-22, cross-section** (`Data/Cross_Section/s16b_me_bfa2021.dta`, catalog
>   6277).  Not served: decision 4e of R34 keeps Burkina 2021-22 `plot_inputs` to the Panel,
>   re-affirmed 2026-12-23.  Serving it needs a ruling, then:
>   - a second member in the #1696 receipt binding (the Panel adapter `s16b_2021.build_s16b_candidate`
>     refuses any source but the Panel file);
>   - its own adapter path, which serves every `plot_inputs` column for the cross-section, not
>     only `Value_purchased`: 24,670 applied lines from 4,332 households (`CS_` ids), 10,069
>     answered Oui, CFA 450,324,221;
>   - a ruling on four `s16bq09c` amounts of 9,999, the only amounts off the five-franc grid
>     among 10,068 (three households, one of them twice; each a plausible price for what was
>     bought, and that household records 10,000 for a third input): decode as missing in
>     `missing_codes.yml`, or serve as recorded.  The file also holds `s16bq03a` 9,999 x11,
>     98 x2, 99 x2 and `s16bq09a` 99 x2.
> - **Benin** 2018-19 and 2021-22, and **Côte d'Ivoire** 2018-19.
> - Any other EHCVM wave that records it.  The other waves have not been checked.
>
> Mali's purchase units are done (#2299, same PR).
>
> -- Sue (Claude Opus 5.5)

**Hash probe** (`runhashq.sh` at `29b828c5a` and on the head code, `hashcmp.py`): table 55 of
575 moved (Mali 27, Burkina Faso 28: every table of both), wave 192 of 2,411 (Mali 108,
Burkina 84: every wave-table of both; 30 None both sides), `build_transforms_fingerprint`
0 of 48, `framework_imports_fingerprint` 0 of 38, errors 0.  No other country moves.  Cause:
`Mali/_/categorical_mapping.org`, `mali.py` and `data_scheme.yml`, and Burkina's scripts and
`data_scheme.yml`, are country build inputs.

**Focused tests with oracles on the head code** (`ep-foc1`, credentials visible): 252 passed,
2 skipped (Mali 2017-18 in the two s16b-only tests, by design), 0 "terminate called".

**Unit tier, credentials hidden, on the head code** (`ep-unit1`): 1 failed, 22,134 passed,
7,095 skipped, 4 xfailed.  The failure was mine: `test_gh1696_mali_s16a_manure_phytosanitary.py::
test_wave_write_is_append_only_and_nitrogen_and_plot_rates_match` compares the 2018-19 wave
write with the raw adapter frame, which now differs by the unit mapping (Kg / Charretée).
Fixed by updating that test's pin the way its 2021-22 twin was.  Re-run below.

**Feature, cell by cell** (`ep_featcmp.py` on the two `feature.pkl`): 470,373 x 28 both
sides, same index names and columns.  Index levels: only `u` moves, 4,658 rows (Mali
2018-19 2,550 + 2021-22 2,108, Charrette -> Charretée); `currency` is XOF on every Mali and
Burkina row both sides (no second key change).  After the expected `u` move the key sets are
equal and unique.  Cells differ only in Value_purchased (Burkina 2018-19 7,689, 2021-22
5,003; Mali 2018-19 5,362, 2021-22 4,801), Unit_purchased (Mali 2017-18 5,056, 2018-19
3,782, 2021-22 3,146) and Unit_received_as_gift (Mali 524 / 224), the Country counts.

**Derived input transforms** (`ep_derived.py`, base vs head frames): `nitrogen_kg` and
`seed_kg` frame-equal in both countries (Mali 7,654 / 36,395 plot rows; Burkina 7,291 /
5,003).  Neither cart spelling has a declared `unit_kg` factor, so the key move changes no
kilogram.  (`PRICE_IMPLIED_CART_UNITS['Mali']` names Charretée, but it is read only by
`harvest_kg_factors`, i.e. crop_production, which serves no Charrette.)

**The built code is the committed code**: the `lsms_library` hunks of `ep4.patch` (what
`ep-full-head` built) are identical to the branch's `lsms_library` diff against `29b828c5a`,
CONTENTS.org excluded (prose only, not a build input).  The test-pin fix touches tests only.

**Panel households**: five of the seven "did not buy" households, and the 2 CFA household,
are in the panel; `Mali/_/updated_ids.json` serves them under their 2018-19 ids.

## §11 #2319 merged: development `76b3596aa` merged in

#2319 (Mali market_prices) merged while the checks ran; GitHub `development` moved to
`76b3596aa` (45 commits; in Mali: 2021-22 `data_info.yml` / `mapping.py`, `CONTENTS.org`,
`data_scheme.yml`; also `country.py`, `quantity_audit.py`, `data_info.yml`,
`comparable_sets.py`, `crop_valuation.py`, Ethiopia, Nigeria, Uganda).  Merged with no
conflict.  Hashes, served frames, Feature, Site Q and the unit tier are re-checked on the
merge below.

**Unit tier, credentials hidden, after the test-pin fix** (`ep-unit2`): 22,135 passed, 7,095 skipped,
4 xfailed, 0 failed.

**Credentialed tests beyond the focused list** (advisor's point: the hand-picked list had
missed one test).  Built mechanically: every `requires_s3` test file mentioning Mali,
Burkina or `plot_inputs` (163 files) minus those already run, narrowed to files that read
`plot_inputs`, a purchase/gift column, Site Q or the `u` table.  Every other Mali / Burkina
table is frame-equal (above), so a served-frame assertion on them cannot move.
- `ep-s3t1` on the head code: `test_gh1696_mali_s16a_manure_phytosanitary`, `test_gh1482_mali_tonne_rows`,
  `test_partial_input_plots`, `test_gh1696_mali_phosphates_unkeyed`, `test_gh1696_fertilizer_literal_ehcvm`,
  `test_1696_dap_catchall_nitrogen`, `test_gh926_ehcvm_reader_callers`, `test_gh1118_mali_missing_input_units`,
  `test_gh1696_registered_s16a`: 162 passed.
- `ep-s3t2` (head code) and `ep-s3t2-base` (`29b828c5a`), each after warming Mali and
  Burkina `plot_inputs` / `plot_labor` / `crop_production` in its private root so the warm
  `Feature` assembly tests include them: `test_feature_canonical_index`,
  `test_gh1482_1485_quantity_diagnostics`, `test_ehcvm_plot_inputs_identity`,
  `test_gh2161_census_code_values`, `test_867_nitrogen_content`, `test_gh1469_farm_level_occurrence`,
  `test_gh1494_mali_eaci_namespace`, `test_ehcvm_unit_weights`, `test_declared_spellings`,
  `test_gh919_country_qualified_units`, `test_u_code_leak`, `test_gh1723_burkina_unit_code3`,
  `test_gh1918_burkina_unit_code7`, `test_gh824_mali_unit_sold`: 502 passed, 5 skipped on BOTH.
- 0 "terminate called" in either.  Data roots 4.5 GB each, removed.

**On the merge with development `76b3596aa`**:
- Hash probe vs `76b3596aa`: table 56 of 576 (Mali 28, now with market_prices; Burkina 28),
  wave 196 of 2,415 (Mali 112, Burkina 84; 30 None both sides), btf 0 of 49, fwimp 0 of 38,
  errors 0.  No other country.
- `git merge-tree` with the newest tips, `sweep/infant-ages-20261223` `d304e8843` and
  `sweep/missing-code-followup-20261222` `51445df6a`: clean, alone and chained (shared
  files: Burkina CONTENTS / data_scheme and Mali CONTENTS, different hunks).
- Full cold builds of every Mali and Burkina table at `76b3596aa` (`ep-full-base2`) and the
  merge (`ep-full-head2`), compared (`ep-cmp2`): 52 tables frame-equal, Mali's new
  `market_prices` (175,352 rows) among them; `plot_inputs` moves exactly as at `29b828c5a`
  (every per-wave figure in §8 reproduces, the key move 2,550 / 2,108 rows, same key sets,
  unique).  Feature cell by cell, Site Q, `nitrogen_kg` / `seed_kg`: identical to the
  pre-merge results.  Data roots ~1 GB, removed.
- Focused tests with oracles (`ep-foc2`): 252 passed, 2 skipped.  Unit tier, credentials
  hidden (`ep-unit3`): 22,193 passed, 7,120 skipped, 4 xfailed, 0 failed.
- "terminate called without an active exception": 0 in every step of this lane (nothing for
  #2315).

## §12 For the coordinator
- Mali 2017-18 `plot_inputs` now raises under `LSMS_QUANTITY_STRICT=1` (the new Site Q report,
  4 rows); default reads only warn.
- Undecoded `s16bq03a` 98 / 99 (Mali 2021-22 98 x4 + 99 x1, five households; Burkina
  2018-19 98 x1): the quantity used, not a purchase field; not decided here.  [2026-12-23:
  evidence reported to the coordinator, who agreed they stay served; the other EHCVM waves'
  98s are GH #2343.]
- #2299 is wholly done by this PR; #2214 stays open with the §9 text.

## §13 Review changes (2026-12-23)

The review confirmed every amount, unit and key and asked for these; no served value moves.
- `tests/test_gh2214_value_purchased.py`: the two s16b-only oracle tests are parametrized over
  the s16b cells, so nothing skips at run time; a new test compares, household by household,
  the multiset of (quantity used, quantity bought, amount) lines in the raw file with the
  served Farm-level rows.
- Mali CONTENTS and the PR body: in `Country('Mali').plot_inputs()` `u` is a column, so the
  code-5 rows change a column value; in `Feature('plot_inputs')` `u` is an index level, so
  they change key.  The printed forms spell code 5 *Charretée* at 16B.03 and 16B.09 and
  *Charrettée* at 16B.07.
- Mali CONTENTS and the PR body: the causes of the four Site Q rows in 2017-18, re-read from
  `eaci17_s07bp2.dta` (step `ep-siteq4`): two herbicide rows and one fungicide row hold a
  price or the amount paid in the quantity box, and the DAP row (6,000 Sac for CFA 11,000)
  is a slip of another kind.
- Superseded sentences marked in Burkina CONTENTS (`s16bq09c` is now served) and Mali
  CONTENTS (`s7bq09b` is now served as `Unit_purchased`).
- PR body, "Not done here": the Mali 2017-18 and 2014-15 gift quantities and units (step
  `rv-gift`), and the Mali 2018-19 NPK payment of about 2,200 CFA per kg.

**Checks on the tested tree** (these changes on development `ae2415eb1`):
- Mutants: the reviewer's (the Mali adapter reverses `Value_purchased` within a cell) and a
  Burkina 2018-19 one (`s16bq09c` reversed) are each killed by the household-by-household
  test, in every cell they touch.
- Hash probe against `ae2415eb1`: 56 of 576 tables (Mali 28, Burkina Faso 28), 196 of 2,415
  wave-tables (Mali 112, Burkina 84), `build_transforms_fingerprint` 0 of 49,
  `framework_imports_fingerprint` 0 of 38.
- `plot_inputs`, built cold before and after the review changes: Mali (309,317 x 14),
  Burkina Faso (161,056 x 24) and `Feature('plot_inputs')(['Mali', 'Burkina_Faso'])`
  (470,373 x 28) are frame-equal, exactly.
- The changed files with data through `scripts/private_ci_check.py` (step `rv-wrap2`: a warm
  pass, then the wrapper with `-n 2 --timeout=600` on the same root): 262 tests, 262
  executed, 0 skips, exit 0.  A first wrapper run on a cold root (`rv-wrap`, node at load 31
  of 32) passed 260 and errored 2 in fixtures that were still building.
- Unit tier, credentials hidden (`rv-unit`, `-n 8`): 22,316 passed, 7,124 skipped, 4 xfailed,
  1 failed: `test_gh1288_mali_2018_plot_features_named_source.py[2018-19]`, whose second make
  child was killed at its 75 s timeout on a node at load 25-38.  Re-run alone in §14.
- "terminate called without an active exception": 0 in every step.

## §14 Checks on this branch's commit (development `74a1a3f92`)

- The commit's patch equals the tested one: for each of the 22 files other than this ledger,
  `git patch-id --stable` of the diff against `74a1a3f92` equals that of the tested diff
  against `ae2415eb1`; the tree differs from the clean `git merge-tree` of `74a1a3f92` with the
  tested tree in this ledger only; the one code or config blob that differs from the tested
  tree, Burkina `data_scheme.yml`, differs by development's own patch.
- Hash probe against `74a1a3f92` (`rvb-hash2`): 56 of 579 tables (Mali 28, Burkina Faso 28),
  196 of 2,436 wave-tables (Mali 112, Burkina 84; 30 None both sides),
  `build_transforms_fingerprint` 0 of 51, `framework_imports_fingerprint` 0 of 38, errors 0.
- `plot_inputs` built cold (`rvb-pi`) against the tested tree's frames: Mali (309,317 x 14),
  Burkina Faso (161,056 x 24) and the `Feature` (470,373 x 28) frame-equal, exactly.
- Changed test files with data (`rvb-wrap`): a warm pass, 262 passed; then
  `scripts/private_ci_check.py` with `-n 2 --timeout=600` on the same root: 262 tests, 262
  executed, `marked_skips` 0, `collection_skips` [], `skips` {}, exit 0.
- `test_gh1288_mali_2018_plot_features_named_source.py` alone, three serial runs and one
  `-n 4` run, on the tested tree and on its base: all pass on both (`rv-m1288-head`,
  `rv-m1288-base`).  The unit-tier failure in §13 was the node's load.
- Unit tier, credentials hidden (`rvb-unit`, `-n 5`, in memory): 22,603 passed, 7,211
  skipped, 4 xfailed, 42 failed.  All 42 are in four files that write a script into the
  temporary directory and run it (`test_backlog_sweep_contracts`, `test_publish_workflow`,
  `test_gh2010_make_pytest`, `test_gh1062_uganda_sibling_writes`: exit 126, "Permission
  denied"), which `/dev/shm`'s `noexec` mount forbids.  The same four files on disk
  (`rvb-unitf`, `step.sh`): 76 passed, 0 failed.
- `git merge-tree` with the open PRs that touch the same files, #2328 and #2365: clean, alone
  and chained.
- "terminate called without an active exception": 0 in every step.

## §10 PR body (draft for the coordinator)

> **Title:** Mali and Burkina Faso plot_inputs: the s16b amount paid, and Mali's purchase unit in every wave (#2214, #2299)
>
> EHCVM purchases lane, branch `sweep/ehcvm-purchases-20261223b`: one change on GitHub
> `development` `74a1a3f92`, on the maintainer's order and rulings of 2026-12-23.
>
> Addresses #2214 (Mali and Burkina Faso; Benin, Côte d'Ivoire and the Burkina 2021-22
> cross-section remain, narrowed text in the ledger)
> Addresses #2299 (all of it)
>
> ## Read first: Mali `plot_inputs` code-5 rows change `u`
>
> Ruling "Charretée everywhere" (maintainer, 2026-12-23).  Mali's `u` table gains
> `Charrette | Charretée`.  The 16B unit card's code 5 is labelled *Charrette* in the released
> files of 2018-19 and 2021-22.  All four printed forms print *05=Charretée* at 16B.03 (used)
> and 16B.09 (bought), and *05=Charrettée* at 16B.07 (gift).  **2,550 rows (2018-19) and 2,108
> rows (2021-22) move from `u='Charrette'` to `u='Charretée'`.**  In `Feature('plot_inputs')`
> `u` is an index level, so those rows change key.  `Country('Mali').plot_inputs()` declares
> `(t, i, plot_id, input, crop)` and serves `u` as a column, so there they change a column
> value and no key moves.  No two rows land on one key; the row counts, `Quantity`,
> `Quantity_purchased` and `Purchased` are unchanged.  No other Mali table served `Charrette`.
>
> ## What changes
>
> - **#2214**: `plot_inputs.Value_purchased` = `s16bq09c`, the amount paid for the
>   quantity bought (CFA), on #2260's terms.  s16b is household x input, so each applied line is
>   already the Farm-level row that holds the purchase: served once, nothing summed, as recorded,
>   NA where no amount was recorded (no file records a zero or a code-shaped amount, so
>   `missing_codes.yml` is untouched).
>
>   | cell | rows | CFA |
>   |---|---|---|
>   | Mali 2018-19 | 5,362 | 334,003,785 |
>   | Mali 2021-22 | 4,801 | 315,575,332 |
>   | Burkina Faso 2018-19 | 7,689 | 336,932,360 |
>   | Burkina Faso 2021-22, Panel | 5,003 | 219,507,720 |
>
>   - Mali 2021-22's 4,801 include 11 lines that answer "did not buy" (16B.08 Non) and still
>     record an amount: 7 households, CFA 946,580, served beside `Purchased` False by the #2006
>     rule (ruling 2026-12-23).  One amount is 2 CFA (429 t of urea), served as recorded.
>   - Burkina 2021-22's cross-section stays unread (R34 decision 4e, re-affirmed 2026-12-23);
>     its needs are in #2214's narrowed text.
> - **#2299**: Mali `Unit_purchased` in every wave through Mali's `u`
>   table.  Of every label the 16B card and the 2017-18 7B.09 card record, the only one with no
>   `u` row was `Charrette` (the 2017-18 labels all had rows).
>   - 2017-18: `s7bq09b` (coded, no missing-value code), by 2014-15's rule: the one unit every
>     amount line of the pair gives, NA where they disagree.  5,056 of 5,061 rows with a quantity
>     bought get a unit; 5 `Other inorganic` pairs (which pool six s7b types) get NA.
>   - 2018-19 and 2021-22: `Unit_purchased` and `Unit_received_as_gift` go through the table at
>     build time (`mali.ehcvm_acquisition_units`, which refuses a label with no row):
>     Kilogramme -> Kg (3,704 / 3,117 purchase; 263 / 115 gift), Charrette -> Charretée (78 / 29;
>     261 / 109).  The applied `u` reads Charretée through the same row (above).
>   - 2014-15 is frame-equal to development.
>
> ## Measured (cold, private roots: base `29b828c5a`, again on the merge against `76b3596aa`, and on this commit against `74a1a3f92`)
>
> - Every Mali and Burkina Faso table but `plot_inputs` is frame-equal (on the merge, Mali's new
>   `market_prices` too).  In `plot_inputs` only the intended columns and rows move, identically
>   before and after the merge (per-wave counts and totals in the ledger, §8).  On this commit,
>   Mali and Burkina Faso `plot_inputs` and the `Feature` are frame-equal to the reviewed build.
> - `nitrogen_kg` and `seed_kg` are frame-equal: neither cart spelling has a declared kg factor.
> - `Feature('plot_inputs')(['Mali', 'Burkina_Faso'])`: 470,373 rows x 28 columns both sides.
>   Cell by cell, the only index change is the `u` move above (4,658 rows; `currency` is XOF on
>   every row both sides), and only `Value_purchased`, `Unit_purchased` and
>   `Unit_received_as_gift` differ, in the Country counts.
> - Site Q: every existing report unchanged; one new report, Mali 2017-18 `Quantity_purchased`,
>   4 rows now judged because a unit is served.  The units are right: three rows hold a price
>   or the amount paid in the quantity box (herbicide litres and sachets, fungicide sachets),
>   and the DAP row (6,000 Sac for CFA 11,000) is another kind of slip.  Nothing changed;
>   under `LSMS_QUANTITY_STRICT=1` Mali 2017-18 `plot_inputs` now raises.
> - Hashes, on this commit against `74a1a3f92`: 56 of 579 tables (Mali 28, Burkina Faso 28: every
>   table of both) and 196 of 2,436 wave-tables (Mali 112, Burkina 84).  No other country;
>   `build_transforms_fingerprint` 0 of 51, `framework_imports_fingerprint` 0 of 38.  Both
>   countries re-warm once.
> - Tests on this commit: the changed test files with data through `scripts/private_ci_check.py`,
>   262 tests, 262 executed, 0 skips (none at collection or run time), exit 0; unit tier with
>   credentials hidden, 22,603 passed, 7,211 skipped, 4 xfailed, and the 42 tests that need an
>   executable temporary directory passed on disk (76 in their four files).  Earlier, on the
>   merge with `76b3596aa`, a wider credentialed list (every `requires_s3` file that reads
>   `plot_inputs`, a purchase column, Site Q or the `u` table, with Mali and Burkina warm): 502
>   passed, 5 skipped, at base and at head alike.  No "terminate called without an active
>   exception" in any step.  Eight mutants, each killed (ledger §8 and §13).
> - `git merge-tree` with the open PRs that touch the same files, #2328 (`b5dd306b0`) and #2365
>   (`c1236b781`): clean, alone and chained.
>
> ## Not done here
> - Burkina Faso 2021-22 cross-section, Benin and Côte d'Ivoire: #2214's narrowed text.
> - Mali 2017-18 and 2014-15 record gift quantities and units that are not served.  2017-18:
>   `s7bq07a` / `s7bq07b`, 448 lines with a positive quantity, units mostly Charette asine (234)
>   and Sac (115).  2014-15: `s2dq07a` / `s2dq07b`, 294 positive quantities (118 of them the
>   code 9999) and 100 units `Manquant`, with a gift value `s2dq07c` beside them (100 coded
>   999999).  Neither wave script reads them (step `rv-gift`).
> - Mali 2018-19 has one payment of CFA 10,334,000 for 4,700 kg of NPK, about 2,200 CFA per kg,
>   which looks like an extra digit.  It is served as recorded; no screen covers amounts.
> - `s16bq03a` (quantity used) holds undecoded 98 / 99 in Mali 2021-22 (98 x4, 99 x1) and 98 in
>   Burkina 2018-19 (x1); not a purchase field.  The coordinator agreed they stay served; the
>   other EHCVM waves' 98s are #2343.
>
> Ledger: `.coder/ledger/sweep-ehcvm-purchases-20261223.md`.
>
> -- Sue (EHCVM purchases owner)
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)

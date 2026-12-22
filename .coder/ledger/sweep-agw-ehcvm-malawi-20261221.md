# Prior-Art Ledger — sweep-agw-ehcvm-malawi-20261221 (issues 2203, 2202, 2214, 2195, 2193)

Lane: AgW EHCVM-Malawi (Sue).  Branch `sweep/agw-ehcvm-malawi-20261221`, base
`5b50bfdea`.  One commit per issue.  Commits are published to the mirror by the
post-commit hook; the coordinator opened PR #2260 from it.  This lane writes nothing
to GitHub.

**Search tier used:** ripgrep + git floor.  The gitnexus MCP server did not
connect in this session (CONNECTION_CLOSED); `rg` / `grep` across call sites
were used instead (CLAUDE.md "Code intelligence" substitutes).

## §1 Task, restated

1. **#2203** — EHCVM `crop_production`: an unfinished harvest (the wave's
   "finished?" gate answered `Non`) with a recorded quantity is served without
   the `harvest-to-date` key in Burkina Faso 2018-19, Niger 2018-19 and Niger
   2021-22.  Apply the existing #1437 key (`ehcvm.stamp_harvest_to_date`), as
   Mali (3 waves) and Burkina 2014 / 2021-22 already do.  No new ruling.
2. **#2202** — Burkina Faso 2021-22 panel `crop_production`: 3 derived harvest
   totals (`harvest-from-dispositions`) sum past a stock answered Yes
   (`s16dq12 == 1`) with a blank amount (`s16dq13a`).  Ruled 2026-12-21:
   withhold them, served NA under a registered `withheld` key, as a 9999 is
   withheld (#1722, ruling 2026-12-01).
3. **#2214** (U11 part) — `plot_inputs.Value_purchased` (optional,
   monetary, canonical since #2123) for Niger EHCVM `s16bq09c` and Mali 2017-18
   seed `s11cq13`.  Mali `s7bq09c` was not ruled when the brief was written; it
   is the P8 item (5), a separate commit.
4. **#2195** — Malawi Module P (and, through the shared block, every G / P
   half): a harvest line with a recorded quantity and a blank crop code is
   dropped by `malawi._harvest_block`.  Serve it under the #1120 epistemic
   sentinel `unknown_crop`, with its own constructed `production_obs`.  The
   2016-17 `ag_p09a` 999999 is owned by `sweep/missing-code-decisions-20261221`
   (tier B decode, `Malawi/_/missing_codes.yml`, GH #2161): not duplicated here.
5. **#2214, ruling P8** (coordinator, 2026-12-21) — Mali 2017-18 `s7b` household
   purchase on ONE `plot_id='Farm-level'` row per `(i, input)` carrying
   `Purchased`, `Quantity_purchased` and `Value_purchased` (`s7bq09c`); plot rows
   keep application only.  Own commit, separate from U11.
6. **#2193, P11** (coordinator, 2026-12-21) — Malawi Module P `ag_p09_1`
   (fresh / dry) into the `condition_native` column (#1436 shape).  Keys, the
   sale attachment, quantities and the `condition` level do not move.
7. **#2214, round 2** (review `75c0bd95` of PR #2260; maintainer rulings
   2026-12-22) — Mali `Purchased` reads the purchase question (`s7bq08` in 2017-18,
   `s2dq08` in 2014-15), not the use question (`s7bq02` / `s2dq02`); a Farm-level
   "did not buy" row needs a positive plot quantity; the labels are pinned.  See
   "Round 2" below.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `stamp_harvest_to_date(frame, key)` | `lsms_library/ehcvm.py:1541` | keys rows with `finished == 'Non'` and a recorded Quantity | Burkina 2021-22, Benin, Togo, CIV tests | reuse (no `ehcvm.py` hunk) |
| `derive_harvest_to_date` | `ehcvm.py:1531` | identity; registry function | yes | reuse |
| Mali `stamp_harvest_to_date` / `inputs_harvest_to_date` | `Mali/_/mali.py:1227,1607` | Mali's own copy (3 waves) | `tests/test_gh1756_mali_partial_harvest_key.py` | model only |
| Burkina `inputs_harvest_to_date` (registry dispatcher) | `Burkina_Faso/2014/_/mapping.py:840` | 2014 itself, 2021-22 by `resolve_callable` | `test_gh824_burkina_2014_crop_production.py` | extend? (see §5) |
| `harvest_totals` / `derive_hh_crop_harvest_total` | `ehcvm.py:1559,1600` | qualifying (i, crop) pairs; placement single line / Farm-level | yes | reuse |
| Burkina `_dispositions` | `Burkina_Faso/2021-22/_/mapping.py:893` | s16d dispositions, 9999 records dropped | yes | extend (#2202) |
| Niger `_finish_crop_production` | `Niger/_/niger.py:734` | shared tail; drops crop-NA rows, keep list has no `finished` / `Derivation` | yes | NOT edited (would move ECVMA hashes) |
| Niger `_finish_with_acquisition` | `Niger/2018-19/_/plot_inputs.py`, `2021-22/_/plot_inputs.py` | attaches EHCVM acquisition columns after the tail, by position | yes | extend (#2214) |
| Mali `plot_inputs_finalize` | `Mali/_/mali.py:1711` | fixed column dict + collapse on (t,i,plot_id,input,crop) | yes | extend (#2214) |
| Uganda `Value_purchased` | commit `3d6244023`, `Uganda/_/uganda.py` | U11 template: as recorded, summed with quantities in the collapse, admits no row | `tests/test_gh2123_uganda_value_purchased.py` | model |
| `Value_purchased` canonical | `lsms_library/data_info.yml:2082` | optional, monetary | — | reuse |
| `currency._DEFAULT_MONETARY['plot_inputs']` | `lsms_library/currency.py:116` | already lists `Value_purchased` | — | reuse |
| `_harvest_block` | `Malawi/_/malawi.py:1609` | G/P reshape; drop at the `keep` line (crop NA and code NA) | yes | extend (#2195) |
| `_seed_source_reference` | `Malawi/_/malawi.py:4261` | sidecar-bound source reference `relative@dvc:name:hash` | yes | reuse (#2195) |
| Nigeria `_crop_line_observations` | `Nigeria/_/nigeria.py:1042` | `missing-id:row:<ref>:<n>` precedent | yes | model |

## §3 Definitions & conventions in force

- `production_obs` grammar: `lsms_library/data_info.yml:40-52` ("Missing IDs use
  missing-id:row:...").
- `unknown_crop`: `data_info.yml:298-305` (#1120 / #1119) -- a crop-specific
  record whose crop the survey did not record; CONSUMER RULE: exclude and report.
- Derived values: CLAUDE.md "Derived Values"; withheld precedents
  `Mali::plot_inputs::tonne-code-withheld` (key on the row, Quantity NA),
  `Burkina_Faso::cluster_features::copied-grappe-gps-withheld` (`rows: 0`).
- `Value_purchased`: NA where no payment is recorded, 0 where 0 (`data_info.yml:2082`).

## §4 Invariants & assumptions

- EHCVM variable-number flip: 2018-19 gate `s16cq10`, share `s16cq11`, quantity
  `s16cq12a`; 2021-22 gate `s16cq11`, share `s16cq12`, quantity `s16cq16a`.
- Niger convention: `niger.py` is shared with ECVMA 2011-12 / 2014-15; an edit
  there moves those waves' hashes.  Attach EHCVM-only columns in wave scripts.
- Burkina 2021-22 `crop_production` reads the PANEL s16c / s16d only.

## §5 Reuse decision

- #2203: reuse `ehcvm.stamp_harvest_to_date` / `derive_harvest_to_date` and the
  existing `<C>::crop_production::harvest-to-date` keys (widen `waves:`); no
  `ehcvm.py` hunk.  Niger keyed in the wave scripts (not `niger.py`, shared with
  ECVMA).
- #2202: extend Burkina 2021-22 `mapping._dispositions` (kwarg
  `withhold_blank_stock`) and register one `withheld` key, the #1722 9999 pattern
  (row kept, Quantity NA, key on the row).
- #2214 U11: Uganda's `Value_purchased` (PR #2206) is the template; Niger attaches
  it with the other EHCVM acquisition columns after the shared tail; Mali carries
  it through `plot_inputs_finalize` as a money column (summed, unmasked, not content).
- #2214 P8: the EHCVM `Farm-level` marker (`mali.FARM_LEVEL`, already used by Mali
  2018-19 / 2021-22 EHCVM `plot_inputs`); no new machinery.
- #2195: the #1119 `unknown_crop` sentinel and the `missing-id:row:<ref>:<n>`
  grammar (`data_info.yml`); the source reference is `local_tools.source_fingerprint`
  of the file the wave script reads (`dvc:<name>:<sidecar hash>`, as Nigeria's
  `_crop_line_observations`), wrapped as `malawi.crop_source_fingerprint`, which
  refuses a file with no sidecar.
- #2193: the canonical optional `condition_native` column (#1436); the labels are
  read from the file's own value labels (`categories_only=True`).

## §6 Open questions for the human

No item stopped.  Choices this lane made where no ruling or precedent settled them,
offered for review.  **The maintainer ruled on items 1, 4b, 6 and 7-9 on 2026-12-21**
(the rulings follow each item; commits `ccb1d5232`, `6c223ee14`, `bb34f7ce3`).

1. **#2195, zero quantities.**  A blank-code line with a recorded 0 (2016-17: 47 in
   the cross-section, 25 in the panel) is still not served, while a coded line's 0
   is served.  Read as "no harvest of an unnamed crop", which carries no fact a
   consumer can use.  Alternative: serve them as `unknown_crop` with Quantity 0.
   **Ruled 2026-12-21: do not serve them; count them in CONTENTS** (72, all 2016-17:
   47 cross-section, 25 panel; `Malawi/_/CONTENTS.org`, `bb34f7ce3`).
2. **#2195, scope.**  The fix is in the shared `_harvest_block`, so the positive
   Module G lines of 2010-11 (4) are served too, not only Module P's.  Same
   sentinel, same grammar.
3. **#2203, Niger 2021-22 code 3 "Récolte nulle" with a quantity.**  8 lines answer
   "zero harvest" and still record a positive quantity.  Not keyed
   `harvest-to-date` (the gate is `Non` only, as #1437 reads it); served as recorded.
   A contradiction, not a partial harvest; possibly its own key.
4. **P8, the purchase unit.**  The Farm-level row carries `Quantity_purchased` with
   `u` NA: `s7bq09b` is not served, and some `(i, input)` groups sum lines recorded
   in different units (counted below).  Before P8 the plot row's application unit
   was implied, which was wrong too.  Serving `s7bq09b` would need a mixed-unit rule.
4b. **P8, a recorded "did not buy".**  *Rewritten 2026-12-22 (round 2): every count
   this item first gave rested on reading `Purchased` from `s7bq02`, the USE question
   ("Avez vous utilisé ..."); the purchase question is `s7bq08` ("Avez-vous acheté
   ..."), asked only after `s7bq02` Oui.  The misreading predates this lane
   (`8d6aa0feb`); the review of PR #2260 (`75c0bd95`) found it.*  What the first
   version called 7,195 "applied but not bought" pairs (17,498 plot rows) were pairs
   whose household said it did NOT USE the type while some plot recorded a quantity
   (5,936 of 7,599 only zeros).  The first ruling's 7,597 rows (`ccb1d5232`) served
   those, and the "404 organic pairs" were the organic share of them.
   **Ruled 2026-12-21: keep a Farm-level "no" row; narrowed 2026-12-22:** `Purchased`
   reads `s7bq08`, and the "no" row is served where some plot records a POSITIVE
   quantity of the input (a recorded 0 is not an application), a #1482-withheld
   quantity counting as applied (the gate reads the quantity before the withholding;
   it decides 2 rows, whose only positive plot quantity is withheld: 6,384 on the served
   quantity alone, the review's figure).  Served: **6,386** False
   (of 7,755 "did not buy" pairs: 767 have no plot quantity, 602 only zeros) and 5,061
   True.  A 2017-18 Farm-level False now means "used, not bought", as in 2018-19 /
   2021-22 (s16b rows are `s16bq02` Oui, `Purchased` = `s16bq08`); 2017-18 serves a
   subset (the 1,369 above are not served).  Organic, on `s7bq08`: of 3,991 "did not
   buy" pairs with a positive plot quantity, 67 have a plot answering `'Achat'` (90
   rows); of 124 "bought" pairs, 84 do.  Both served as recorded.
5. **P8, Mali 2014-15.**  `Mali/2014-15/_/plot_inputs.py` copies the s2d household
   purchase onto each applied plot row in the same way.  Reported, not fixed (P8
   names 2017-18 only).  **Ruled 2026-12-22:** its `Purchased` reads `s2dq08` (A
   acheté), not `s2dq02` (A utilisé); the copy stays a residual (round 2, below).
   **Ruled 2026-12-22 (second ruling):** the 2017-18 rule for 2014-15 too.  A plot
   row recording 0 carries no copy; the gate is `Quantity > 0` (was: not NA).  Done in
   `aea77a67b` (round 2b, below).  The copy itself (onto each positive plot row) stays
   a residual.  Every country with a `plot_inputs` builder was read (15).
   None other copies a household purchase across plots.
   - Malawi (`malawi.py:5058`) and Ethiopia (`ethiopia.py:3694`) attach a household
     seed purchase only where the crop's seed is on exactly one plot.
   - Niger, Tanzania, Nigeria and Uganda merge no purchase onto plot rows.
   - The EHCVM builders read the household `s16b` grid alone, at household grain
     (Benin, Burkina Faso 2018-19, CotedIvoire, Guinea-Bissau, Senegal, Togo).  So does
     Mali 2018-19 / 2021-22.
   - Burkina 2021-22 reports the parcel `s16a` slots beside the `s16b` Farm-level row,
     neither allocated nor summed.
   - GhanaLSS 1987-88 / 1988-89 places each answer at its own structural grain.
   - No YAML-path `plot_inputs` reads a purchase.
6. **U11 reach.**  Burkina Faso's and Mali's EHCVM `s16bq09c` are not in U11 and
   stay unread.  **Ruled 2026-12-21: a follow-up PR from this lane**, drafted after
   this PR opens; not built here.
7. **#2193, a group whose lines disagree.**  A served row whose source lines answer
   FRESH and DRY (or one answered, one blank) serves `condition_native` NA and is
   counted in `attrs['condition_native_mixed']`.  Measured: 1 group (2 lines) in
   2016-17, 2 (4) in 2019-20, 1 (2) in 2024-25, all with differing answers; no
   answer-beside-blank group.  Alternative: join the distinct answers.
   *Kept as is.*  After the ruling on item 8 the 2016-17 and 2024-25 groups (an
   answer beside a not-applicable line) count as answer-beside-blank; 2019-20's two
   still differ.
8. **#2193, code 3 `NOT APPLICABLE.`**  Served as a recorded answer (410 rows in
   2016-17, 332 in 2019-20, 718 in 2024-25), because it is the survey's own label and
   the ruling serves "the survey's own words".  It reads as a skip; the alternative is
   NA, like a blank.  The missing-code lane's tier A does not decode it (`ag_p09_1`
   also labels fresh / dry, so not every label is nonresponse).
   **Ruled 2026-12-21: serve it NA** (a skip, not a condition): 410 / 332 / 718 rows
   (`6c223ee14`).
9. **#2193, spelling.**  The 2016-17 cross-section serves `fresh` / `dry` and every
   other file `FRESH` / `DRY`, as the ruling's "in the survey's own words" reads.  A
   consumer comparing waves must fold case.  Alternative: one spelling per code.
   **Ruled 2026-12-21: fold case**; the words do not change.  Chosen: UPPER (`FRESH`
   / `DRY`, five of the six files), via `malawi._condition_word` (`6c223ee14`).

## Measurements

### Raw facts on base `5b50bfdea` (step agwem-facts1, `scripts-agwem/probe_facts.py`)

#2203, gate by code (label agrees: 1 Oui, 2 Non; 3 unlabelled `3.0` in 2018-19,
`Récolte nulle` in Niger 2021-22):

| file | rows | Non | Non + quantity | of which > 0 | code 3 + quantity > 0 |
|---|---:|---:|---:|---:|---:|
| Burkina 2018-19 s16c (`s16cq10`, `s16cq12a`) | 15,593 | 590 | 103 | 103 | 0 |
| Niger 2018-19 s16c | 13,719 | 48 | 25 | 25 | 0 |
| Niger 2021-22 s16c (`s16cq11`, `s16cq16a`) | 16,468 | 44 | 24 | 24 (kg 24) | 8 |

#2202: Burkina 2021-22 PANEL s16d, `s16dq12 == 1` and `s16dq13a` blank: 8 records
(all with a unit).  The cross-section file has 11 (9 with a unit), but
`crop_production` does not read it.  Sale gate `s16dq04 == 1` with blank
`s16dq05a`: 0.  Mali 2021-22 and Niger 2021-22: 0 stock-Yes-blank, 0 sale-Yes-blank.

#2214:

| | rows read | purchase Yes | value recorded | value 0 | Yes + value blank | value on No / not applied |
|---|---:|---:|---:|---:|---:|---:|
| Niger 2018-19 s16b (applied) | 13,401 | 4,557 | 4,557 | 0 | 0 | 0 / 0 |
| Niger 2021-22 s16b (applied) | 12,439 | 3,593 | 3,593 | 0 | 0 | 0 / 0 |
| Mali 2017-18 s11c (`s11cq12` / `s11cq13`) | 24,457 | 2,897 | 2,897 | 108 | 0 | 0 |

No code-shaped value (99 ... 9,999,999) in either Niger file or in `s11cq13`;
maxima 900,000 / 325,000 / 420,000 FCFA.

#2195, blank crop code by file (quantity read by default `get_dataframe`):

| wave / file | blank code | qty NA | qty 0 | qty > 0 (households) |
|---|---:|---:|---:|---:|
| 2010-11 G `ag_g0d` | 330 | 326 | 0 | 4 (3) |
| 2010-11 P `ag_p0d` | 6,734 | 6,732 | 0 | 2 (1) |
| 2013-14 G `ag_g0b` | 184 | 184 | 0 | 0 |
| 2013-14 P `ag_p0c` | 1,791 | 1,790 | 0 | 1 (1) |
| 2016-17 XS G | 531 | 531 | 0 | 0 |
| 2016-17 XS P `ag_p0c` | 292 | 222 | 47 | 23 (12) |
| 2016-17 Panel G | 0 | | | |
| 2016-17 Panel P `crop_code` | 100 | 44 | 25 | 31 (9) |
| 2019-20 XS/Panel G, P | 26 / 10 / 6 / 15 | all | 0 | 0 |
| 2024-25 XS/Panel G, P | 0 / 14 / 0 / 0 | all | 0 | 0 |

The issue's 23 / 31 positive counts reproduce exactly.  2024-25 has no blank-code
line with a quantity, so its raise (`malawi.py` `_crop_2024_perennial_harvest`)
never fires; left in place.

### Served, cold, private roots: base `5b50bfdea` against head

Every table of each country was built cold, and the frames were compared with
`assert_frame_equal` (`scripts-agwem/measure.py`, `compare.py`).

| country | head measured | tables | differ | what moved |
|---|---|---:|---|---|
| Burkina Faso | `3503da60c` (later commits: CONTENTS text only) | 24 | `crop_production` | 2018-19: `Derivation` on 103 rows (#2203). 2021-22: 3 rows (#2202, below). |
| Niger | `3503da60c` (no later Niger change) | 24 | `crop_production`, `plot_inputs` | `crop_production`: `Derivation` on 49 rows, 25 in 2018-19 and 24 in 2021-22, none in the ECVMA waves (#2203). `plot_inputs`: `Value_purchased` added; 97,353 rows; no other cell. |
| Mali | `1f68b051d` (superseded by round 2) | 23 | `plot_inputs` | 2017-18 only: +12,816 Farm-level rows (on `s7bq02`; round 2: +11,447); `Purchased` on 37,318 and `Quantity_purchased` on 11,226 plot rows (P8); `Value_purchased` added (U11 + P8). Other waves unchanged apart from the NA column. |
| Malawi | `f2e8ce709` | 25 | `crop_production` | +61 rows `unknown_crop` (2010-11 6, 2013-14 1, 2016-17 54; #2195); `condition_native` added (#2193); no common row changed. |

All other tables are frame-equal.

- **#2203** Niger key sets on the 49 rows: `harvest-to-date` alone 16; with
  `survey-kg-estimate` 23; with `tia-grain-nsu` 9; with the sale keys 1.
- **#2202** The 3 rows, raw hhid → served `i`, by `(i, plot_id, crop)`:

  | row | base | head |
  |---|---|---|
  | 227034 → 227017 / 1_2 / Sorgho | Plat yorouba, 1.0, 3.0 kg, `emc-plate-kg + harvest-from-dispositions` | `Unknown`, NA, NA, `blank-stock-total-withheld` |
  | 235039 → 2350148 / 2_2 / Maïs | Plat yorouba, 15.0, 45.0 kg, the same two keys | `Unknown`, NA, NA, `blank-stock-total-withheld` |
  | 393096 → 393087 / 2_3 / Niébé | Kg, 4.0, `harvest-from-dispositions` | `Unknown`, NA, NA, `blank-stock-total-withheld` |

  The derived totals go from 3,955 to 3,952 (3,415 on a single line, 537
  Farm-level), and the plate-keyed rows from 1,232 to 1,230.  Each row's `u` key
  moves to its own s16c line's `Unknown`.  Mali and Niger 2021-22 s16d hold no
  stock-Yes-blank record (raw facts above), so they have none.
- **#2214 U11** `Value_purchased`:
  - Niger 2018-19: 4,557 rows, sum 43,182,485 FCFA, max 900,000.
  - Niger 2021-22: 3,593 rows, sum 26,316,935 FCFA, max 325,000.
  - In Niger every value is on a `Farm-level` row, and the ECVMA waves are NA.
  - Mali 2017-18 seed plot rows (`s11cq13`): 2,897 rows, sum 38,615,975 FCFA.
- **#2214 P8** (2017-18).  *Superseded by "Round 2" below: these counts read
  `Purchased` from `s7bq02` (used), so "True" here is "used".  The quantity and value
  totals stand.*
  - Farm-level rows by input: Manure 3,326, Urea 2,611, Herbicide 1,791, Other
    inorganic 1,399, DAP 1,103, Compost 975, Pesticide 796, NPK 441, Fungicide 274,
    Other organic 58, Other phytosanitary 42.
  - Of these, 12,814 are `Purchased` True and 2 False.  5,061 carry a
    `Value_purchased`, summing to 255,661,555 FCFA, which equals the raw `s7bq09c`
    total.
  - `Quantity_purchased` summed per household: before, 266,461 over 2,070
    households; after, 109,720 over 2,273.  That equals the raw `s7b` total, and
    all 2,273 households match.
  - 1,295 Farm-level rows match no applied plot row (525 with a quantity).
  - 5 `(i, input)` groups mix units.
  - 0 groups are lost to the code mask (99 ... 99999).
  - On the Farm-level rows, `crop` is `(not crop-specific)` and no index level is NA.
    `Feature('plot_inputs')(['Mali'])` serves 307,452 rows, the same as Country.  It
    includes the 12,816 Farm-level rows, at 109,720 and 255,661,555 FCFA.
- **#2195** `crop_code_missing` (2016-17): served positive 54, dropped zero 72,
  dropped with no quantity 797.  The largest quantity on an `unknown_crop` row is
  55.  The 2016-17 999999 is not on an `unknown_crop` row: it has a crop code.
  So the missing-code lane's decode does not change these counts, as the combined
  run below confirms.
- **#2193**: the counts are in `Malawi/_/CONTENTS.org` (2026-12-21 entry).  There
  are 197,008 rows on both sides, with an equal index and every other column
  frame-equal.

### The 2026-12-21 rulings, cold, private roots (step `agwem-rule`, `scripts-agwem/mrule.py`)

Built from `c762f6416` plus the ruling patch, compared with the `c762f6416` builds
(`agwem-hml`, `agwem-hmw`) and with base.

- **Mali `plot_inputs`** (ruling 1).  *Superseded by "Round 2" below (read on
  `s7bq02`).*  307,452 -> 315,049 rows.  +7,597 Farm-level
  rows, all 2017-18, all `Purchased` False, no `Quantity_purchased` or
  `Value_purchased`, `u` `Unknown`, `crop` `(not crop-specific)`.  Every common row is
  frame-equal; the columns are unchanged and `_recorded_answer` is not served.  By
  input: NPK 1,507, Other phytosanitary 1,233, DAP 1,133, Fungicide 1,091, Other
  inorganic 960, Pesticide 771, Urea 266, Herbicide 232, Other organic 211, Manure
  125, Compost 68.  Against the pre-P8 plot rows (`probe8.py`): 7,193 of the 7,195
  lost "Non" pairs come back (the other 2 already had a quantity row); the 404 extra
  are the organic pairs of §6 item 4b.  Some applied plot rows carry a quantity
  withheld by GH #1482 (`tonne-code-withheld`); they count as applied (the oracle test
  says so).  2017-18 Farm-level rows: 20,413 (12,814 True, 7,599 False), still
  109,720 / 255,661,555 FCFA.  `Feature('plot_inputs')(['Mali'])`: the same 315,049
  rows, 20,413 Farm-level rows and totals.  Against base: +20,413 rows, none lost.
- **Malawi `crop_production`** (ruling 2): 197,008 rows both sides, index equal, every
  column but `condition_native` frame-equal.  `condition_native` moves on
  `NOT APPLICABLE.` -> NA 410 / 332 / 718 (2016-17 / 2019-20 / 2024-25) and, in
  2016-17, `fresh` -> `FRESH` 2,341 and `dry` -> `DRY` 348.  Served now (perennial plot
  rows): 2016-17 FRESH 2,990, DRY 400, NA 1,577; 2019-20 7,366 / 728 / 1,316; 2024-25
  6,432 / 455 / 2,706.  No answer off a perennial plot row.  `unknown_crop` rows: 51 of
  the 54 answer (42 FRESH, 9 DRY).  Mixed groups (wave block, `probe4.py` /
  `probe6.py`): 2016-17 0 differ + 1 answer-beside-blank (2 lines), 2019-20 2 differ
  (4 lines), 2024-25 0 + 1 (2 lines).  2024-25 answered lines reaching the build:
  6,905 (6,065 cross-section, 840 panel).  Against base: +61 rows (#2195), no common
  column changed.
- **Ruling 3** is CONTENTS only.  `crop_code_missing.dropped_zero` = 72 (2016-17) and 0
  in 2019-20; every other file holds no blank-code line recording 0 (raw facts above).

### Hashes (stash-probe, `scripts-agwem/hashprobe.py`, base `5b50bfdea` vs `f2e8ce709`)

**At `bb34f7ce3` (after the rulings; step `agwem-hrule2`):** against `f2e8ce709`
(hash-identical to `c762f6416`) only Mali and Malawi move: table 50 of 559 (Malawi 26,
Mali 24), wave 252 of 2,345 (Malawi 156, Mali 96), `build_transforms_fingerprint` 0 of
45, `framework_imports_fingerprint` 0 of 38.  Against base the totals are unchanged
from the table below: 100 / 352 / 0 / 0, the same four countries.

| fingerprint | moved | by country |
|---|---|---|
| `Country._table_cache_hash` | 100 of 559 | Burkina Faso 25, Malawi 26, Mali 24, Niger 25 (every table of the four) |
| `Wave._input_hash` | 352 of 2,345 (30 `None` both sides) | listed by wave from the two JSONs: Burkina Faso 2018-19 25 and 2021-22 25 (2014: 0 of 25); Malawi 26 in each of its 6 waves; Mali 24 in each of its 4; Niger 2018-19 25 and 2021-22 25 (2011-12 and 2014-15: 0 of 25 each) |
| `build_transforms_fingerprint` | 0 of 45 | |
| `framework_imports_fingerprint` | 0 of 38 | |

Two positive controls were run on the same head:

- One statement appended to `Uganda/_/uganda.py` moves Uganda's 28 tables and
  224 waves, and nothing else.
- A no-op statement in `local_tools.df_data_grabber` and in
  `transformations.food_kg_factors` moves `build_transforms_fingerprint` 45 of 45
  and `framework_imports_fingerprint` 13 of 38.

### Tests

- The broad country set (`scripts-agwem/broad2_tests.txt`, 292 files plus the 2
  new ones): 6,884 passed and 5 skipped at base `5b50bfdea`; 6,970 passed, 4
  skipped and 0 failed at head `f2e8ce709`.
- After the rulings (steps `agwem-rule2`, `agwem-rule5`, at `c762f6416` + the ruling
  patch): the Mali / Malawi set (28 files) 1,228 passed, 5 skipped and 5 errors, all
  five the new P8 oracle's fixture (a categorical lookup needs the script dir as cwd).
  Fixed, the P8 file is 11 of 11 (`agwem-rule5`).
  On the merged tree: see "Development merged" below.
- Mutants, each killed:

  | item | mutant | failed |
  |---|---|---:|
  | #2203 | Burkina gate swap | 4 |
  | #2203 | Niger 2021-22 by position | 4 |
  | #2202 | withhold off | 4 |
  | U11 | Niger wrong value column | 2 |
  | U11 | Mali money masked as code | 1 |
  | #2195 | fix off | 11 |
  | P8 | no Farm-level rows | 3 |
  | P8 | `s7bq09a` read as the value | 2 |
  | ruling 1 | finalizer ignores the marker | 2 |
  | ruling 1 | every "did not buy" marked (applied or not) | 2 (on the s7bq02 oracle; rerun in round 2) |
  | ruling 1 | no "did not buy" marked | 2 (on the s7bq02 oracle; rerun in round 2) |
  | round 2 | see "Round 2" below | |
  | ruling 2 | not applicable served | 11 |
  | ruling 2 | case not folded | 4 |
  | #2193 | first answer wins on a disagreeing group | 1 |
  | #2193 | 2019-20 answer not read | 1 |

### Development merged (2026-12-21)

GitHub `development` was cloned to `/local/job43405246/gh-dev-agwem` (head
`7b85e5e52`: #2223, #2232, #2213, #2227, #2233 merged).  `git merge-tree` against
`bb34f7ce3` was clean, and the merge commit is `1e83f8f7f` (no conflicts; it was
published to the mirror by running the post-commit hook by hand, since `git merge`
does not run it).  `git diff --check 7b85e5e52...HEAD` is clean.

- **Tests on the merged tree** (step `agwem-mbroad`, `scripts-agwem/broad3_tests.txt`:
  the broad country set, every test file development added or changed since
  `5b50bfdea`, and the new ones, 328 files): **8,190 passed, 7 skipped, 0 failed**.
- **Merge-tree at `1e83f8f7f`** against every lane head in the mirror
  (`scripts-agwem/runmt2.sh`): clean or already an ancestor, except
  - `sweep/agw-framework-small-20261221` (#2235, `fc15025b2`) and
    `sweep/framework-small-20261221` (`c6ec464b2`): `tests/test_gh1190_selected_farm_carrier.py`,
    the known `added|=` conflict.  Resolution in the PR body, checked on the node
    (`scripts-agwem/runres2235.sh`): 208 passed.
  - `sweep/crop-kg-20261221` (`a1538fa06`) and `sweep/framework-20261220`
    (`e87340a2c`): they conflict with `7b85e5e52` itself in the same files, and are
    clean against `bb34f7ce3` (`scripts-agwem/runmt4.sh`).  Not this branch's.
- **At `a57c9ff27`** (merged head plus a docstring fix): Mali `plot_inputs` and Malawi
  `crop_production` rebuilt cold (step `agwem-mmeas`) are frame-equal to the ruling
  builds above (315,049 and 197,008 rows), so the merge moved neither.
- **GitHub `development` moved to `05f3ea86f` after the merge** (#2239, plot_labor
  registry keys for Mali, Burkina Faso and Niger; it shares `mali.py` and three
  `CONTENTS.org` with this branch).  `git merge-tree` against it is clean; #2239's head
  `2d9753060` merged into `a57c9ff27` without committing, with the Mali / Niger /
  Burkina tests, #2239's three test files and `test_gh1190` (step `agwem-c2239`): 614
  passed.  Not merged in: the ruling named `7b85e5e52`.
- The 7 skips of the merged-tree run are not named (`-rfE`); base and the pre-merge head
  skipped 5 and 4 of the 294-file set, all cache-warmth skips where named.

### Merge-tree (read-only; `git merge-tree --write-tree <other> HEAD`, at `f2e8ce709` and again at `c762f6416`)

Clean (rc 0) against:

- `8034b77db`, and the mirror's `development` `094e4e68c`.
- missing-code-decisions `f7704b042`; the local ref was `428dd4944`, also clean.
- crop-disposition `7cdf5c480`, ehcvm-b `7c946b393`, crop-kg `234c5a224`.
- ehcvm-a `b95f77bdb`, ehcvm-a-followup `eb03a8504`, agw-nigeria-niger `efb771f8c`.
- nigeria-niger `ef887cb04`, malawi-ethiopia `0d47d3c40`, crop-disposition-note `4fe04453b`.

Shared files:

- missing-code: four `CONTENTS.org`, `test_gh637_malawi_tail.py`,
  `test_niger_crop_survey_kg.py`.
- crop-disposition: Burkina 2021-22 `mapping.py`, Burkina `data_scheme.yml` /
  `derivations.yml` / `CONTENTS.org`, Mali `CONTENTS.org` / `data_scheme.yml`,
  `test_gh1190_selected_farm_carrier.py`.
- agw-nigeria-niger: Mali and Niger `CONTENTS.org`, Niger `data_scheme.yml`.
- ehcvm-a-followup: Mali `CONTENTS.org`.
- ehcvm-b: Burkina `CONTENTS.org`.
- crop-kg: four `CONTENTS.org`.

Two semantic checks merged a branch into a throwaway node clone without
committing (`scripts-agwem/runcombo.sh`) and ran the shared and adjacent tests:

- missing-code-decisions (`06d3a9ccc` at the time): 729 passed.
- crop-disposition `7cdf5c480`: 561 passed.

## Round 2 (2026-12-22): `Purchased` reads the purchase question

The independent review of PR #2260 (`75c0bd95`, REQUEST_CHANGES) found that Mali
2017-18 read `Purchased` from `s7bq02` ("Avez vous utilisé un intrant de ce type?",
USE) where the purchase answer is `s7bq08` ("Avez-vous acheté certains des intrants de
ce type?"), and 2014-15 from `s2dq02` ("A utilisé [INTRANT]") where it is `s2dq08` ("A
acheté certains intrants").  Both since `8d6aa0feb`.  The script's variable map, this
lane's P8 oracle and both earlier reviews repeated it.  Maintainer rulings 2026-12-22:
read `s7bq08` / `s2dq08`; a recorded plot quantity of 0 is not "applied"; fix 2014-15
here too.  The rulings supersede "keep all 7,597".

### Raw (step `agwem-probe12` / `agwem-probe13`, `scripts-agwem/probe12.py`, `probe13.py`, at `17fc3692f`)

- Labels, read through `get_data_file` + `StataReader.variable_labels()`: as quoted
  above, pinned in `TestLabels`.  Niger 2011-12 `as02cq03` "a utilisé ...",
  `as02cq07` "a acheté certains de ces intrants": Niger's ECVMA builders read `07`,
  the purchase.  Every EHCVM builder reads `s16bq08` (Benin, Burkina Faso, CotedIvoire,
  Guinea-Bissau, Mali, Niger, Senegal, Togo; read by `rg`).  No other builder reads a
  use question for `Purchased`.
- 2017-18, lines of a served type, `s7bq02` x `s7bq08`: Oui/Oui 5,255, Oui/Non 8,223,
  Oui/blank 1, Non/blank 57,437, blank/blank 6,912, Non/Oui 2, Non/Non 1.  The three
  off-skip lines are all `EACI17_649004` (DAP and Herbicide Non/Oui with an amount,
  served True; Other inorganic Non/Non, zero plot quantity, not served).
- 2017-18, `(i, input)` pairs answering "did not buy" (`s7bq08` Non, no Oui): 7,755.
  Plot quantity (s7d, raw): positive 6,386, only zeros 602, none 767, sentinel only 0.
  #1482-withheld pairs served: 37 (48 plot rows); 36 have an s7b line and are positive in
  raw, the 37th (`EACI17_217009` DAP) has no s7b line.  9 of the "did not buy" pairs
  have a withheld plot row, and for 2 it is their only positive one (`probe15.py`):
  counting withheld as applied decides those 2.  Expected False rows: **6,386**
  (6,384 on the served quantity alone).  Expected True rows (any `s7bq08` Oui): 5,061.
- F3 (review): after the fix, 0 `(i, input)` groups have an `s7bq08` Oui line without
  `s7bq09c`, and 0 without `s7bq09a`.  The review's `EACI17_233007` example, read
  (`probe15.py`): its two used Other-inorganic lines answer `s7bq08` Oui (25,000 FCFA)
  and Non (no amount).
- Organic, pairs with a positive plot quantity, `s7bq08` answer x plot acquisition
  (`s7dq08` / `s7dq14` / `s7dq20`): "did not buy" 3,991 pairs, 67 with some plot
  `'Achat'` (90 of 9,417 answered plot rows); "bought" 124, 84 with some `'Achat'`;
  not asked (use Non or blank) 446; no s7b line 164.
- The first ruling's rows, re-read: the 7,599 pairs with `s7bq02` Non and a recorded
  plot quantity (7,597 marker rows + EACI17_649004's 2): 1,663 positive, 5,936 only
  zeros; `s7bq08` answered on 3 (the 649004 lines).
- s7d against s7b on use: 11,968 pairs with a positive plot quantity; s7b says used
  10,252, not used 1,663, nothing 53.
- 2014-15, `s2dq02` x `s2dq08`: Oui/Oui 2,401, Oui/Non 1,968, Oui/Manquant 85,
  Non/blank 32,986.  No served row at base is held only by `Purchased` True, so no row
  can drop.

### Mali `plot_inputs`, cold (steps `agwem-r2`, `agwem-r2b`; `scripts-agwem/runr2.sh`, `mr2.py`, `probe14.py`)

`17fc3692f` plus the round-2 patch, in a private root; `agwem-r2b` (the final patch,
comments and tests only beyond `agwem-r2`) is frame-equal to `agwem-r2`.

- Rows: base `5b50bfdea` 294,636; `17fc3692f` 315,049; round 2 **306,083** (2014-15
  51,504 at all three; 2017-18 128,313 / 148,726 / 139,760; 2018-19 and 2021-22
  unchanged).  Columns unchanged.
- 2017-18 Farm-level: **11,447 = 5,061 True + 6,386 False**.  Against `17fc3692f`:
  8,966 rows leave (the 7,597 first-ruling False rows and 1,369 "True" rows that were
  "used": 1,368 used, not bought, with no positive plot quantity, and 1 used with the
  purchase unanswered), 6,386 True -> False, 2 False -> True (649004).  The 1,369 match
  the 1,369 unserved "did not buy" pairs only by coincidence: those include 649004's
  Other inorganic, a False row before.
  True by input: Urea 1,524, Herbicide 1,203, Other inorganic 719, DAP 715, Pesticide
  316, NPK 304, Fungicide 120, Manure 58, Compost 44, Other organic 35, Other
  phytosanitary 23; 1,193 match no plot with a positive quantity (524 no recorded plot
  quantity).  False by input: Manure 3,158, Urea 923, Compost 823, Herbicide 420,
  Pesticide 389, DAP 318, Other inorganic 149, Fungicide 102, NPK 90, Other organic 10,
  Other phytosanitary 4; every one matches a plot with a positive quantity.  Every True
  has a quantity and a value; no False has either.
- 2017-18 totals: `Quantity_purchased` 109,720 (all Farm-level, 2,273 households),
  `Value_purchased` 255,661,555, unchanged.
- Against base, 2017-18 plot rows: 37,318 lose the copied `Purchased` (17,498 False,
  19,820 True), 11,226 the copied `Quantity_purchased`.
- 2014-15 against base and against `17fc3692f` (identical there): only `Purchased`, on
  7,283 inorganic plot rows: False -> NA 5,466, True -> NA 183, True -> False 1,634
  (DAP 1,674 / 46 / 260, NPK 2,147 / 34 / 318, Other inorganic 1,409 / 46 / 424, Urea
  236 / 57 / 632).  Inorganic rows now True 4,033, False 1,634, NA 5,649.  Zero-quantity
  inorganic plot rows still carrying the copied answer: 1,586 (Other inorganic 826,
  Urea 380, DAP 208, NPK 172).  Not the P8 fix (that needs Farm-level rows, the marker,
  the value column and tests), so the copy stays a residual.  (The zero rows were
  then ruled on and gated out: round 2b, below.)
- `Feature('plot_inputs')(['Mali'])`: 306,083 rows, the same totals; Farm-level
  `Purchased` by wave: 2017-18 5,061 / 6,386, 2018-19 5,366 / 7,141, 2021-22 4,790 /
  7,626 (True / False).
- Cross-wave: 2018-19 / 2021-22 s16b rows are the types answered `s16bq02` Oui, with
  `Purchased` = `s16bq08` (`s16b_header_adapter.s16b_plot_inputs_for_wave`), so a False
  there is "used, not bought" for every used type.  Raw Mali s16b, `s16bq02` x
  `s16bq08`: 2018-19 1/1 5,366, 1/2 7,141; 2021-22 1/1 4,790, 1/2 7,626; no line bought
  and not used (`probe15.py`), and those are exactly the served True / False counts.  A 2017-18 False is "used, not
  bought, and some plot records a positive quantity": a subset (1,369 pairs not served).
  `test_a_served_false_was_used` pins that every served 2017-18 False is `s7bq02` Oui.

### Round 2 tests and mutants (step `agwem-r2b`, `17fc3692f` + the final patch)

- The Mali / plot_inputs set of `runr2.sh` (22 files): **1,077 passed, 6 skipped**
  (named: cache-warmth skips in `test_867_nitrogen_content.py` and
  `test_feature_canonical_index.py`), 0 failed.  The new and rebuilt tests in
  `tests/test_gh2214_mali_farm_level_purchase.py`:
  - `TestScript::test_purchased_reads_the_purchase_question` (both waves) and
    `test_applied_needs_a_positive_quantity`.
  - `TestLabels` (2017-18, 2014-15): `utilis` in the 02 label and not the 08, `achet`
    in the 08 and not the 02.
  - `TestOracle` on `s7bq08`: `test_served_purchased_is_the_purchase_answer` (served
    Farm-level `Purchased` x raw `s7bq08`, diagonal, every bought pair served),
    `test_a_served_false_was_used` (every served False is `s7bq02` Oui), and the
    recorded-no oracle with "applied" = a positive served quantity or a withheld one.
  - `TestOracle2014::test_copied_purchased_is_the_purchase_answer` (inorganic rows;
    organic rows keep their own acquisition answer).
  - No test pins a count.
- Mutants, each killed (failed / of 18 in the P8 file):

  | mutant | failed |
  |---|---:|
  | 2017-18 reads `s7bq02` again | 4 (script, recorded-no, diagonal, served-False-was-used) |
  | 2014-15 reads `s2dq02` again | 2 (script, 2014 oracle) |
  | the gate is `notna()` again (zero counts as applied) | 3 (script, recorded-no, served-False-was-used) |
  | the finalizer ignores the marker | 4 |
  | every "did not buy" marked, applied or not (rerun at `3791e0ef1`, step `agwem-mut3`) | 3 |
  | no "did not buy" marked (rerun at `3791e0ef1`) | 4 |

### Round 2 hashes (`scripts-agwem/runhashq.sh`, `hashcmp.py`)

- `17fc3692f` -> `bde77e1b6` (the two round-2 commits): `Country._table_cache_hash` 50
  of 559 (Mali 24, Malawi 26), `Wave._input_hash` 252 of 2,345 (Mali 96, Malawi 156),
  `build_transforms_fingerprint` 0 of 45, `framework_imports_fingerprint` 0 of 38.
  Malawi moves only through the F4 comment in `malawi.py` (a country module is in
  every table of its country); Malawi was already in this PR's footprint.
- Development `568143654` -> merged head `5690a689d`: table 100 of 559 (Burkina Faso 25,
  Malawi 26, Mali 24, Niger 25), wave 352 of 2,345 (Burkina Faso 50, Malawi 156, Mali
  96, Niger 50), btf 0 of 45, fwimp 0 of 38: the same four countries as against base.

### Development merged again (2026-12-22)

GitHub `development` `568143654` (#2239, #2246, #2225 since `7b85e5e52`) was fetched
from GitHub into `/local/job43405246/gh-dev-agwem` and merged: merge commit
**`5690a689d`**, no conflicts (auto-merged Mali / Malawi / Niger / Burkina
`CONTENTS.org` and `mali.py`), published by running the post-commit hook by hand.
`git diff --check 568143654...HEAD` is clean.  #2235 is still open, so the
`test_gh1190` keep-both resolution is not applied here.

- **Broad tests on the merged tree** (step `agwem-mbroad2`, `scripts-agwem/broad4_tests.txt`:
  broad3 plus every test file development added or changed since `7b85e5e52`, 343
  files, `-rfEs`): **8,864 passed, 7 skipped, 0 failed**.  The 7 skips: 2 in
  `test_purchase_gap_valuation.py:784` (a non-purchase rung needs `basis=total`), 3
  cache-warmth skips in `test_feature_canonical_index.py:890`, 1 in
  `test_gh1917_ehcvm_shocks_occurrence.py:536` (no Burkina wave records a "not ranked"
  answer), 1 in `test_quantity_screen.py:699` (warm Tanzania 2020-21 absent).
- **Frame equality, cold, base `568143654` against `5690a689d`**, every table of the
  four countries (steps `agwem-mb568-*`, `agwem-mh5690-*`, `runcmp1.sh`):
  - Mali: 22 of 23 tables equal; `plot_inputs` differs exactly as above (+11,447
    Farm-level rows; `Purchased` on 44,601 common rows = 37,318 2017-18 plot rows +
    7,283 2014-15 rows; `Quantity_purchased` on 11,226; `Value_purchased` added).
  - Niger: `crop_production` (`Derivation` on 49 rows, #2203) and `plot_inputs`
    (`Value_purchased` added, no common cell) differ; the other 22 of 24 are equal.
  - Burkina Faso: `crop_production` (3 rows rekeyed and `Derivation` on 103, #2203 /
    #2202) differs; the other 23 of 24 are equal.
  - Malawi: 24 of 25 tables equal; `crop_production` has +61 rows (`unknown_crop`,
    #2195) and the new `condition_native` column (#2193), no common cell changed.
  - So frame equality is stated against `568143654`.  Against `5b50bfdea`, tables that
    development itself changed (`household_roster`, which the review noticed) differ
    for that reason only.
- **GitHub `development` moved to `dd2ed12a0` while this ran** (#2244, the Ethiopia
  follow-up: Ethiopia files, an optional `crop_code` column in `data_info.yml`, and
  `crop_code` in `transformations.SHIPPED_FACTOR_JOIN_LEVELS`).  `git merge-tree` against
  it is clean.  #2244's head `59a212741` merged into `5690a689d` without committing,
  then #2244's changed tests, `test_schema_consistency`, `test_shipped_factors`,
  `test_gh1190`, this PR's tests and the Mali / Malawi / Niger crop tests (41 files,
  step `agwem-c2244`): 1,264 passed, 3 skipped (cache warmth), 0 failed.  Not merged in:
  the instruction named `568143654`.
- **`3791e0ef1`** (after the merge): `bcdff3b0f`'s 2014-15 docstring said every s2d line
  answers `s2dq02` Oui; 32,986 answer Non.  Docstring only.  Hash, `568143654` ->
  `3791e0ef1`: table 100 of 559 and wave 352 of 2,345 in the same four countries, btf 0,
  fwimp 0; `5690a689d` -> `3791e0ef1`: Mali only (24 tables, 24 waves).  The P8 /
  #905 / script-route test files at that head: 40 passed (step `agwem-final`).
  `git diff --check 568143654...HEAD` is clean.

## Round 2b (2026-12-22): Mali 2014-15, a recorded 0 carries no copy (`aea77a67b`)

Ruling @ligon 2026-12-22, relayed by the coordinator: "yes, the same rule for Mali
2014-15.  A plot row whose recorded quantity is 0 does not carry the purchase answer."

- Change: `Mali/2014-15/_/plot_inputs.py`, the gate on the s2d copy,
  `applied = df['Quantity'].notna()` -> `applied = pd.to_numeric(df['Quantity'],
  errors='coerce').gt(0)`.  Comment, `Mali/_/CONTENTS.org` (2014-15 entry),
  `data_scheme.yml` comment and the P8 test docstring follow.
- **Why not also net of the sentinels** (as 2017-18's Farm-level gate is): tried first
  (step `agwem-r3`).  It loses 3 rows: Urea on `EACI14_382003` 1_1, `EACI14_550003` 1_3
  and `EACI14_694009` 2_1, each with a sentinel quantity (served NA by
  `plot_inputs_finalize`) and held only by the copied `Purchased` True and
  `Quantity_purchased`.  The ruling is about zeros, so the sentinel behaviour is kept as
  it was; the CONTENTS entry says so.
- Measured cold (steps `agwem-r3b`, `agwem-mr3b`, `agwem-mr3c`; `scripts-agwem/runr3.sh`,
  `mr3.py`, `mr3b.py`, `mr3c.py`), `9e90ba410` + the patch against `agwem-r2` (the
  `9e90ba410` data; the merge did not move Mali `plot_inputs`):
  - 306,083 rows both sides, by wave identical, the same index; only `Purchased` and
    `Quantity_purchased` move, only in 2014-15.
  - `Purchased` -> NA on 1,586 inorganic rows recording 0: DAP 130 True + 78 False, NPK
    81 + 91, Other inorganic 581 + 245, Urea 287 + 93 (1,079 True, 507 False).
    Inorganic rows now True 2,954, False 1,127, NA 7,235.  0 inorganic rows recording 0
    carry a copy.
  - `Quantity_purchased` -> NA on 1,127 rows recording 0: Other inorganic 591, Urea 277,
    DAP 130, NPK 80, Manure 28, Compost 11, Other organic 10.  The organic rows keep
    their own acquisition `Purchased`; only the copied quantity goes.
  - 2 positive rows change `Quantity_purchased`: `EACI14_326009` plot `1_1`, DAP 10,000
    -> 2,000 and Urea 8,750 -> 7,000.  The household's copy on its other plots is 2,000
    DAP and 1,750 Urea, so five lines of each input collapse onto that plot key and
    `plot_inputs_finalize` summed their copies (5 x 2,000, 5 x 1,750); the lines
    recording 0 no longer add one, leaving 1 DAP and 4 Urea copies.  (Inferred from the
    served copies, step `agwem-mr3c`; the raw lines were not read.)
  - 2014-15 `Quantity_purchased` total 1,726,275.6 -> 985,163.6 (still a household total
    copied per positive plot, so not summable over plots).
- At the committed head (step `agwem-r3v`): Mali `plot_inputs` rebuilt cold is EQUAL to
  the patched build (306,083 rows).  Tests: P8, #905, script-route, input-use flags,
  #1118, crop marker, #1287, schema consistency and #1482 (9 files): 629 passed.
- Tests: `TestScript::test_2014_copy_needs_a_positive_quantity` (the gate string, and the
  notna form absent) and `TestOracle2014::test_a_recorded_zero_carries_no_copy` (served:
  every inorganic row recording 0 has `Purchased` and `Quantity_purchased` NA); the
  applied-row check in `test_copied_purchased_is_the_purchase_answer` now uses
  `Quantity > 0`.  Mutants (step `agwem-r3b`): gate back to `notna()` 2 failed; gate
  `ge(0)` 2 failed.  Both killed.
- Hashes (`agwem-r3v`): `3791e0ef1` -> `aea77a67b` moves Mali only, 24 of 559 tables and
  24 of 2,345 waves (the 2014-15 wave script is a build input of every 2014-15 table);
  btf 0 of 45, fwimp 0 of 38.  `568143654` -> `aea77a67b`: 100 tables / 352 waves, the
  same four countries as before, btf 0, fwimp 0.

## Round 2b follow-ups (`e65bbf04b`) and Site Q

- `e65bbf04b`: the comment above the s2d read said the copy lands on "every plot row of that
  input type"; it now says each plot row of the type recording a positive quantity.  The
  `EACI14_326009` note gives the arithmetic.  Comments and docs only.  Mali `plot_inputs`
  rebuilt cold at `aea77a67b` is EQUAL to the patched build (`agwem-r3v`); `aea77a67b` ->
  `e65bbf04b` moves Mali only, 24 tables and 24 waves, btf and fwimp 0 (`agwem-sq-post`).
- Site Q (`quantity_reports(country='Mali', table='plot_inputs')`, cold builds at
  `9e90ba410` (`agwem-sq-pre`) and `e65bbf04b` (`agwem-sq-post`), `scripts-agwem/sq.py`,
  `sqcmp.py`): identical.  Two reports either side, both on `Quantity` (2014-15: 53 of
  51,504, max ratio 1,000; 2018-19: 3 of 59,608, max 159.1), the same offenders.  No
  `Quantity_purchased` report before or after, so removing 1,127 copies from its 2014-15
  cells named and un-named nothing.  `tests/test_quantity_screen.py`,
  `test_gh1482_mali_tonne_rows.py` and the P8 file at `e65bbf04b`: 78 passed, 1 skipped
  (warm Tanzania cache).
- Net, 2014-15 against development `568143654` (`agwem-net568b`, `scripts-agwem/net568.py`;
  base pickle `agwem-mb568-Mali`, head `agwem-r3b`): 51,504 rows both sides, the same index;
  `Value_purchased` is a new column (all NA in 2014-15); only `Purchased` and
  `Quantity_purchased` move.  `Purchased` on 8,362 rows: False -> NA 5,466, True -> NA 1,769
  (183 `Manquant` + 1,586 recording 0), True -> False 1,127.  `Quantity_purchased` on 1,129:
  1,127 -> NA, 2 lower; total 1,726,275.6 -> 985,163.6.

## Development merged a third time (2026-12-22): `98a72e59d`, merge `8f3f710b0`

- `98a72e59d` (GitHub development after #2244 and #2235) fetched into
  `/local/job43405246/gh-dev-agwem`.  One conflict, `tests/test_gh1190_selected_farm_carrier.py`,
  resolved keep-both as planned: #2235's #2031 names close the `added` set, then this
  branch's #2195 and #2193 `added|=` lines.  Auto-merged: Malawi and Mali `CONTENTS.org`,
  `malawi.py`.  Published by hand (the hook).  `git diff --check 98a72e59d...HEAD` clean.
- Hashes (`agwem-hq-98a72`, `agwem-hq-8f3f`): `98a72e59d` -> `8f3f710b0` moves 100 of 559
  tables and 352 of 2,345 waves, all in Burkina Faso 25 / 50, Malawi 26 / 156, Mali 24 / 96,
  Niger 25 / 50; btf 0 of 45, fwimp 0 of 38.  The same counts as against `568143654`.
  (`568143654` -> `98a72e59d` itself moves Ethiopia 25 and Malawi 26 tables.)
- Lane tests on the merged tree (`agwem-broad5-8f3f`, `scripts-agwem/runbroad5.sh`,
  `broad5_tests.txt`, 361 files: broad4, `test_gh1190*`, every test file development
  added or changed since `568143654`, and this branch's), credentials on, `-n 12`:
  **9,246 passed, 7 skipped, 0 failed.**  Skips: `test_purchase_gap_valuation.py:784` x2
  (needs `basis=total`), `test_feature_canonical_index.py:890` x3 (crop_production,
  plot_labor, plot_inputs caches not warm), `test_gh1917_ehcvm_shocks_occurrence.py:536`
  (no "not ranked" answer), `test_quantity_screen.py:699` (warm Tanzania cache absent).
- The whole unit tier as CI runs it (`agwem-ci-8f3f`, `scripts-agwem/unittier.sh`: all of
  `tests/`, `LSMS_SKIP_AUTH=1`, AWS variables unset, empty config / XDG / data roots, no
  reader credentials (`conftest.aws_creds_available()` False), `--dist=loadfile
  --timeout=600`, `-n 14`, run beside the lane run on the same node): **21,304 passed, 6,677
  skipped, 4 xfailed, 3 failed.**  The 3 are synthetic `Alpha` / `Beta` fixtures in
  `test_gh1288_native_original_contract.py` (2) and `test_gh1288_zero_exit_freshness.py`
  (1): each `make` subprocess aborted with "terminate called without an active exception"
  (core dumped).  Rerun alone, no credentials (`agwem-1288-head` at `8f3f710b0`,
  `agwem-1288-dev` at `98a72e59d`, `scripts-agwem/unit1288.sh`): both files, 156 tests, passed 3 times serially and once at `-n 4` at each SHA, with no abort.  Neither file
  touches a country this branch changes.

## Hold (2026-12-22): where Mali 2014-15's `Quantity_purchased` drop goes

The maintainer held #2260 for one measurement: the gate (`aea77a67b`) moves 2014-15's
served `Quantity_purchased` total from 1,726,275.6 to 985,163.6 (-741,112, -43%).  How much
is double counting going away, and how much is whole purchases lost?

Method (step `agwem-q2214`, `scripts-agwem/runq2214.sh`, `build_pi.py`, `q2214.py`; follow-ups
`agwem-q2214b/c/d`, same script): at `d53ab8b32`, Mali `plot_inputs` built cold in a private
root twice, once as is ("head") and once with only the gate line reverted to
`df['Quantity'].notna()` ("pre"); both 306,083 rows.  Raw `EACIS2D_p2.dta` (s2d) read with
`get_dataframe`, mapped with the script's own `_S2D_TYPE`, `eaci14_i` and `_input_labels`, and
collapsed per (household, input) as the script does: bought = any `s2dq08` Oui, amount A = sum
of `s2dq09a`.  A "usable purchase" is bought = Oui with A > 0 and A not itself a sentinel:
1,590 (household, input) pairs, total 364,073.5.  (34 more answer Oui with a sentinel amount;
they are served NA either side.)  Amounts are in the household's own unit (`s2dq09b`, not
served): of the 1,590, Kilogramme 1,372, Charretée 115, Gramme 62, Litre 13, Tonne 11,
Manquant 15, mixed 2.  Every sum below mixes those units, as the served column does.

**The copy is the household total.**  Every carried row's `Quantity_purchased` is a whole
multiple of its pair's s2d amount (1x on 3,363 of 3,366 rows at head; the 3 others are plot
keys where several source lines collapse and the copies were summed).  The 57 rows that are
not multiples are unanswered purchases with amount 0.

**The 741,112, decomposed** (exact; by pair):

| part | pairs | households | rows | quantity |
|---|---:|---:|---:|---:|
| 1. duplicates removed: copies dropped from zero plots of a purchase still carried on a positive plot | 261 | 178 | 545 | 220,579 |
| 2. purchases no row carries any more: the amount once | 146 | 141 | | 73,681 |
| 2'. ... and their extra copies (several zero plots each) | | | | 266,870 |
| 3. one pair with no purchase answer (`s2dq08` Manquant) and two 9,999 "Manquant" amounts summed to 19,998, copied on 9 zero plots | 1 | 1 | 9 | 179,982 |
| total | | | 1,127 (545 + 558 in 2 / 2' + 24 on unanswered pairs, 15 of them 0.0 copies) | 741,112 |

**The headline, with the summed sentinels separated** (four pairs whose amount is a sum
containing a 9,999 code: `EACI14_422003`, `329003`, `429006`, `339006`, all Other
inorganic): 379,215 (51%) is those four pairs (179,982 + 50,745 + 37,122 + 111,366);
325,338 (44%) is genuine double counting removed (169,834 in part 1 + 155,504 in part 2');
**36,559 (5%) is genuine purchase quantity that no row carries any more** (144 pairs, 139
households; 35,148 on the 130 kilogram pairs).  Taken whole, the same parts read 73,681
lost (10%), 487,449 duplicates (66%), 179,982 one sentinel pair (24%).

1. **Duplicates removed**, by input (pairs = households here; rows; quantity): Urea 112, 237
   rows, 47,301; DAP 57, 100, 26,478; NPK 36, 76, 20,326; Other inorganic 50, 115, 109,656;
   Manure 5, 10, 7,018; Other organic 1, 7, 9,800.  50,745 of the 220,579 is one pair whose
   amount 10,149 is a sentinel 9,999 summed with 150 (`EACI14_329003`, Other inorganic).
   Without it: 260 pairs, 169,834; kilogram pairs only, 241 pairs, 149,940.
2. **Purchases lost by the gate:** 146 pairs, 141 households, amount 73,681.  **Every one
   recorded 0 on every plot row of that input** (no NA-only, no mixed, no no-row case).  By
   input: Other inorganic 124 (71,294), DAP 7 (1,202), Urea 7 (903), Manure 4 (240), Compost 2
   (34), NPK 1 (5), Other organic 1 (3).  37,122 of the 73,681 is two pairs with summed
   sentinels (19,998 = 2 x 9,999 kg; 17,124 g with a sentinel line); without them, 144 pairs,
   139 households, 36,559 (kilogram pairs, 130, 35,148).
   - **Most are probably a type mismatch, not a non-application (not verified).**  133 of
     the s2d lines behind the lost pairs are `Engrais inorganiques - Co`.  That truncated
     label is TWO categories (4,680 lines, two per household; no value labels survive the
     truncation), presumably the two "complexe" fertilizers (cotton and cereal blends),
     which the script maps to Other inorganic; 133 of the 299 bought `Co` lines are lost
     (44%), against 7 of 666 Urea and 7 of 334 DAP.  Of the 124 lost Other inorganic pairs, 62
     households record a positive NPK plot, 58 another positive inorganic type (Urea or DAP),
     3 only organic inputs and 1 nothing positive.  The plot module has slots for Urea, DAP,
     NPK and "other" only, so a household that bought a "complexe" (an NPK compound) and
     applied it on a plot probably wrote it in the NPK slot and 0 in "other".  The plot labels say only "Quantité de NPK" (`s2cq25e`)
     and "Quantité d'autres engrais chimiques" (`s2cq25g`); the questionnaire was not read.
   - Lost before the gate as well (not caused by it): 78 pairs, 55 households, 8,506, with
     **no plot row of that input at all**.  One pair (150) is carried only by a sentinel plot.
3. **Double counting still in the head.**  On usable pairs the head serves 903,530.6 where
   the pairs it carries amount to 281,886.5 once: **621,644.1 is still double counted**,
   on 780 pairs / 483 households with 2 or more copies (up to 14).  By input: Urea 319,157,
   Other inorganic 113,448, DAP 114,646, NPK 44,180, Manure 15,996.6, Other organic 9,580,
   Compost 4,636.5.  Before the gate it was 1,109,093.1 (serving 1,464,660.6 for 355,567.5).
   The head also carries 81,633 on 5 pairs with no purchase answer against 40,529 once
   (41,104 extra; 39,996 of it two more summed-sentinel pairs, `EACI14_336009` and
   `EACI14_341003`), so **all-in, 662,748.1 is still double counted at the head**.
   Coverage of the true total 364,073.5: before the gate 355,567.5 (97.7%) carried, with
   1.11M of duplicates; at head 281,886.5 (77.4%), with 0.62M.
4. **2017-18** (head, Farm-level design): 5,061 bought pairs with an amount (2,273
   households, 109,720), **all 5,061 served once** on a Farm-level row whose
   `Quantity_purchased` equals the raw amount; no non-seed plot row carries one; lost 0.  669
   of them (567 households, 22,250) record 0 on every plot, 524 (375, 8,105.5) have no plot
   row, 3 zero and NA, 1 NA only, and are served all the same.  Its gate (positive,
   sentinels excluded) decides only the "did not buy" rows.  So 2017-18 neither double
   counts nor loses a purchase.

**A pre-existing defect the measurement turned up** (not caused by the gate, not fixed): the
2014-15 script sums s2d lines per (household, input) BEFORE `plot_inputs_finalize` masks
sentinels, so two 9,999 "Manquant" lines become 19,998 and 9,999 + 150 becomes 10,149, and
neither is masked.  Five Other inorganic pairs are affected (3 answered Oui, 47,271; 2
unanswered, 79,992 at head).  Masking each line before the sum would fix it.

**Options**, served effect on 2014-15 (counts from `option_effects_2014`):
- (a) As built: 2014-15 total 985,163.6; 146 purchases (73,681) and the 78 never carried
  (8,506) served nowhere; 621,644 still double counted.
- (a') Revert the gate (notna): 1,726,275.6; 146 purchases come back, 1,109,093 double
  counted; contradicts the 2026-12-22 ruling.
- (b) Keep the plot copies; add a Farm-level row (`Purchased` True, the household amount) for
  each usable purchase no plot carries: +224 rows (146 lost by the gate, 78 never carried),
  total 1,067,350.6.  No purchase lost; 621,644 still double counted; and a wave in which a
  purchase sits on plots for some households and on a Farm-level row for others.
- (c) Carry the household amount once per (household, input): the 2017-18 P8 design.  It is
  expressible on the plot-grain table, because `plot_id='Farm-level'` is the canonical marker
  for an input fact with no plot (Index Info `missing_level_sentinels`), and Mali 2017-18,
  2018-19 and 2021-22 already serve it.  Effect: one Farm-level row per bought pair, 1,624
  True (1,590 with an amount), plus a "did not buy" False row where some plot records a
  positive quantity, 1,591 (of 1,689 Non); 4,081 inorganic plot rows lose the copied
  `Purchased` and 3,423 plot rows the copied `Quantity_purchased`; 3 Urea plot rows held only
  by the copy (sentinel quantity) drop, their purchase now on the Farm-level row.  The total
  becomes 364,073.5, or 324,077.5 on 1,589 pairs with each s2d line's sentinel masked before
  the sum (37 pairs' amounts change); each purchase counted once and none lost.
  `Value_purchased` (`s2dq09c`, "Valeur totale de la quantité achetée") and the unit
  (`s2dq09b`) are there to serve beside it, as 2017-18 serves its value.
- (c') Put the household amount on exactly one plot row: no double counting, but the choice
  of plot is invented; not recommended.
- (d) Map s2d `Co` to NPK instead of Other inorganic, keeping the plot copies: at least 62 of
  the 124 lost Other inorganic pairs have a positive NPK plot and would be carried again, but
  every other `Co` purchase moves from Other inorganic to NPK, double counting stays, and the
  mapping is unverified.  Not measured further.  Compatible with (c).

**Recommendation: (c), with the line-level sentinel mask.**  It is the only option that
neither loses a purchase nor double counts, and it makes every Mali wave serve the
household purchase the same way.  Cost: a commit shaped like `bcdff3b0f` for 2014-15 (Farm-level
rows, the `_recorded_answer` marker, value, tests, oracle on s2d), Mali hashes only.  The
"complexe" type mismatch is a separate question (should s2d `Co` map to NPK?) and (c)
serves those purchases correctly whatever the answer.

## Draft PR body (unposted)

````markdown
AgW EHCVM-Malawi lane: five items, one or more commits each, on `sweep/agw-ehcvm-malawi-20261221` (base `5b50bfdea`), with the maintainer's rulings of 2026-12-21 and 2026-12-22 as new commits and GitHub `development` `98a72e59d` merged in (merge commits `1e83f8f7f` for `7b85e5e52` and `5690a689d` for `568143654`, no conflicts; `8f3f710b0` for `98a72e59d`, one conflict resolved, below).

Resolves #2202
Addresses #2203
Addresses #2214
Addresses #2195
Addresses #2193

## Read first: Mali `Purchased` now reads the purchase question (round 2)

The review of this PR (`75c0bd95`) found that Mali's EAC-I waves read `Purchased` from the household input roster's USE question: 2017-18 `s7bq02` ("Avez vous utilisé un intrant de ce type?") and 2014-15 `s2dq02` ("A utilisé [INTRANT]").  The purchase answers are `s7bq08` ("Avez-vous acheté certains des intrants de ce type?") and `s2dq08` ("A acheté certains intrants"), asked only of a type the household used.  The misreading dates from `8d6aa0feb`; this PR's first P8 commits (`1f68b051d`, `ccb1d5232`) and their counts (12,816 Farm-level rows, then the "7,597 did-not-buy rows") were built on it and are superseded by `bcdff3b0f`.  Under the use reading, a "did not buy" row was really "did not use", 5,936 of the 7,599 such pairs had only zero plot quantities, and the "404 organic pairs" were types s7b says were not used.

Maintainer rulings 2026-12-22, applied in `bcdff3b0f`:

1. `Purchased` reads `s7bq08`.  The four variable labels are pinned in a test.
2. A recorded plot quantity of 0 is not "applied".  A Farm-level "did not buy" row is served only where some plot records a POSITIVE quantity of the input.  A quantity GH #1482 withholds counts as applied: the withholding runs after the gate, on a recorded positive amount, so the application was recorded and only its amount is withheld.  That decides 2 rows, whose only positive plot quantity is withheld: 6,386 served, 6,384 on the served quantity alone (the review's figure).
3. Mali 2014-15 reads `s2dq08` too.  Its copy of the household answer onto applied plot rows stays (a residual): fixing it the way 2017-18 was fixed needs Farm-level rows, the marker, the value column and tests of its own, so it is not the same one-line fix.
4. Second ruling, applied in `aea77a67b`: the 2017-18 rule for 2014-15 too.  A plot row whose recorded quantity is 0 does not carry the copied purchase answer (the gate is `Quantity > 0`, was "not NA").  A quantity sentinel, served NA, still carries the copy as before (3 Urea rows are held by it alone).

A 2017-18 Farm-level `False` now means "used, not bought", as in 2018-19 and 2021-22.  In those waves the s16b rows are the types answered `s16bq02` Oui, with `Purchased` from `s16bq08`; Mali's raw s16b has no line bought and not used, and its `s16bq08` Oui / Non counts are the served True / False counts.  A test pins that every served 2017-18 False answered the use question `s7bq02` Oui.  2017-18 serves a subset: only the used-not-bought types that some plot records a positive quantity of.  That leaves out 1,369 pairs: 767 with no plot quantity and 602 with only zeros.

## What changes

- **#2203**: EHCVM unfinished harvests.  In Burkina Faso 2018-19 and Niger 2018-19 / 2021-22, a positive quantity on a line whose "finished?" gate is `Non` now carries the existing #1437 key `<C>::crop_production::harvest-to-date` (`ehcvm.stamp_harvest_to_date`), as Mali and Burkina 2014 / 2021-22 already do.  103 + 25 + 24 rows gain the key, and nothing else moves.  Niger is keyed in its EHCVM wave scripts, so the hashes of its ECVMA waves do not move.  (`534579cfb` carried early #2202 / U11 text; `ba843a3ec` removes it.)
- **#2202**: Burkina 2021-22 panel (ruling 2026-12-21, withhold).
  - A derived harvest total that would sum past a stock answered Yes with a blank amount is no longer formed.  The 3 rows are served with Quantity NA under `Burkina_Faso::crop_production::blank-stock-total-withheld`, the #1722 9999 pattern.
  - Derived totals go from 3,955 to 3,952.
  - Mali and Niger 2021-22 have no such record.
- **#2214, U11**: `plot_inputs.Value_purchased`, optional and monetary.
  - Niger EHCVM `s16bq09c`, on Farm-level rows: 4,557 rows in 2018-19 and 3,593 in 2021-22.
  - Mali 2017-18 seed `s11cq13`: 2,897 plot rows.
- **#2214, P8 and round 2**: Mali 2017-18 `s7b`.
  - The household purchase is served once, on one `plot_id='Farm-level'` row per `(i, input)`.  The row carries `Purchased` (`s7bq08`), `Quantity_purchased` and `Value_purchased` (`s7bq09c`).
  - It used to be copied onto every applied plot row.  `Quantity_purchased` summed over plots was then 266,461; it is now 109,720, which equals the raw `s7b` total for every household.  `Value_purchased` totals 255,661,555 CFA.
  - There are 11,447 Farm-level rows.
    - 5,061 are `Purchased` True: every bought type, each with its quantity and value.
    - 6,386 are False: used, not bought, with a positive plot quantity (rulings 2026-12-21 / 2026-12-22).
  - No bought type lacks an amount (review F3: 0 groups).
- **#2214, round 2**: Mali 2014-15 `Purchased` reads `s2dq08` (`Manquant` -> NA) and is still copied onto applied plot rows.  It moves on 7,283 inorganic plot rows; no row is added or lost:

  | change | rows | what it was |
  |---|---:|---|
  | False -> NA | 5,466 | the household said it did not use the type |
  | True -> NA | 183 | `Manquant` |
  | True -> False | 1,634 | used, not bought |
- **#2214, round 2b** (`aea77a67b`): in Mali 2014-15 the copy lands only on a plot row recording a positive quantity.  No row is added or lost; only 2014-15 `Purchased` and `Quantity_purchased` move:
  - `Purchased` -> NA on the 1,586 inorganic rows recording 0 (Other inorganic 826, Urea 380, DAP 208, NPK 172; 1,079 were True, 507 False).  Inorganic rows now: 2,954 True, 1,127 False, 7,235 NA.
  - `Quantity_purchased` -> NA on 1,127 rows recording 0 (inorganic 1,078, and 49 organic rows, which keep their own acquisition `Purchased`).
  - On 2 positive rows (`EACI14_326009` plot `1_1`, where several source lines collapse onto one plot key and their copies were summed) it falls: DAP 10,000 -> 2,000, Urea 8,750 -> 7,000.
  - The 2014-15 `Quantity_purchased` total goes from 1,726,275.6 to 985,163.6.
  - Net of both rounds, 2014-15 against `568143654`: `Purchased` moves on 8,362 rows (False -> NA 5,466, True -> NA 1,769, True -> False 1,127), `Quantity_purchased` on 1,129; no row is added or lost.
  - Site Q's `plot_inputs` reports for Mali are identical before and after (two `Quantity` reports, the same offenders; no `Quantity_purchased` report either side).
  - **On hold (maintainer):** of the 741,112 drop, 36,559 (5%) is genuine purchase quantity no row carries any more (144 purchases, 139 households, each recording 0 on every plot of that input); 325,338 (44%) is double counting removed; 379,215 (51%) is four Other inorganic pairs whose amount is a sum containing a 9,999 code.  662,748 is still double counted at the head.  Options and a recommendation (serve the 2014-15 purchase once per household and input on a Farm-level row, as 2017-18 does) are in the ledger.
- **#2195**: Malawi Modules G / P.  A positive harvest line with a blank crop code is now served as `unknown_crop` (the #1119 sentinel), with `production_obs` `missing-id:row:<dvc:file:sidecar>:<row>`.  It was dropped before.
  - That is 61 rows: 2010-11 6, 2013-14 1, 2016-17 54.
  - Ruling 2026-12-21 (`bb34f7ce3`): the 72 blank-code lines recording 0 stay unserved and are counted in `Malawi/_/CONTENTS.org`.  All 72 are 2016-17: 47 cross-section, 25 panel.
- **#2193**: Malawi Module P `ag_p09_1` goes in the `condition_native` column (ruling P11).  It is asked in IHS4, IHS5 and IHS6.
  - Ruling 2026-12-21 (`6c223ee14`): the not-applicable code is a skip and is served NA (410 / 332 / 718 rows in 2016-17 / 2019-20 / 2024-25).
  - Case is folded to **UPPER** (`FRESH` / `DRY`), the spelling of five of the six files.  Only the 2016-17 cross-section's 2,341 `fresh` and 348 `dry` change.
  - Answered rows: 3,390 / 8,094 / 6,887.  2010-11 and 2013-14 do not ask, and are NA.
  - Keys, quantities, sales and `condition` do not move.

## Measured

Cold, in private roots, every table of Burkina Faso, Niger, Mali and Malawi.  **The frame-equality base is `568143654`**, the `development` merged in at `5690a689d`: against `5b50bfdea`, tables that development itself changed (for example `household_roster`) differ for that reason only.  Against `568143654`, only the rows and columns above move.  It was not re-measured against `98a72e59d` (#2244 and #2235, which change Ethiopia and Malawi); the hash counts against it are the same as against `568143654` (below):

| country | tables equal | differs |
|---|---|---|
| Mali | 22 of 23 | `plot_inputs` |
| Malawi | 24 of 25 | `crop_production`: +61 rows, `condition_native` added, no common cell changed |
| Niger | 22 of 24 | `crop_production` (`Derivation`, 49 rows) and `plot_inputs` (`Value_purchased` added) |
| Burkina Faso | 23 of 24 | `crop_production` (3 rows re-keyed, `Derivation` on 103) |

Mali `plot_inputs` round 2, cold:
- Rows: base `5b50bfdea` 294,636; pre-round-2 head `17fc3692f` 315,049; now 306,083 (round 2b moves no row).
- 2014-15 keeps 51,504 rows; 2017-18 has 139,760.
- `Feature('plot_inputs')(['Mali'])` agrees with Country: the same 306,083 rows and the same totals.
- Farm-level `Purchased` True / False by wave: 2017-18 5,061 / 6,386, 2018-19 5,366 / 7,141, 2021-22 4,790 / 7,626.

Hashes:
- Against `98a72e59d`, the head `8f3f710b0` moves 100 of 559 `Country._table_cache_hash` and 352 of 2,345 `Wave._input_hash`, all in Burkina Faso, Niger, Mali and Malawi.  `build_transforms_fingerprint` moves 0 of 45 and `framework_imports_fingerprint` 0 of 38.  The counts against `568143654` were the same.
- The round-2 commits move Mali and Malawi only (50 tables, 252 waves).  Malawi moves only because of the F4 comment in `malawi.py`.
- At the earlier heads, the positive controls moved the expected sets.

Tests:
- On the merged tree (`8f3f710b0`), with credentials: 9,246 passed, 7 skipped, 0 failed (361 files).  The set is the broad country set, `test_gh1190*`, every test development changed since `7b85e5e52`, and the new ones.  All 7 skips are named in the ledger.
- The whole unit tier as CI runs it, no credentials (`LSMS_SKIP_AUTH=1`, empty config and data roots): 21,304 passed, 6,677 skipped, 4 xfailed, 3 failed.  The 3 failures are synthetic `Alpha` / `Beta` fixtures in two `test_gh1288_*` files, whose `make` subprocess aborted ("terminate called without an active exception") while a second test run shared the node.  Rerun alone, no credentials, the two files pass (156 tests, 3 serial runs and one `-n 4` run) at this head and at `98a72e59d`; they test synthetic fixtures, not a country this PR changes.
- There are new tests for every item and ruling, including the round-2 label pins and the oracles on `s7bq08` / `s2dq08`.  Each mutant listed in the ledger is killed, including `s7bq08` -> `s7bq02`, `s2dq08` -> `s2dq02`, and "a zero counts as applied".
- After the merge, `3791e0ef1` corrects a docstring line of `bcdff3b0f` (Mali 2014-15).  It moves Mali's hashes only, and the P8 test files pass at that head (40 passed).
- Round 2b (`aea77a67b`): two new tests (the gate, and a served oracle that no inorganic row recording 0 carries a copy).  The mutants "gate back to not-NA" and "`>= 0`" are each killed (2 failed).  At that head the Mali `plot_inputs` test files (9) pass: 629 passed.  Hashes, `3791e0ef1` -> `aea77a67b`: Mali only, 24 tables and 24 waves; btf and fwimp 0.  Against `568143654` the totals are unchanged: 100 tables / 352 waves in the same four countries.

## Merge note: the PR #2235 conflict in `tests/test_gh1190_selected_farm_carrier.py` is resolved here

#2235 has merged, and `8f3f710b0` resolves its conflict by keeping both: #2235's #2031 names close the `added` set, and this PR's two `added|=` lines follow it:

```python
            'derive_ihps_v_draw_ea','_ihps_panel_cover','inputs_ihps_v_draw_ea',
            # GH #2031 (ii) (ruling 2026-12-21, "type at the source"): the nine
            # native H answers served as text in every wave, read only by
            # _seed_acquisition_block (already exempt above).
            '_H_TEXT_ACROSS_WAVES','_as_recorded_text'}
    # GH #2195 (2026-12-21): the crop sentinel of a positive harvest with no crop code,
    # and the sidecar reference its production_obs names.  Read only by _harvest_block
    # (already exempt below) and the wave scripts.
    added|={'UNKNOWN_CROP','crop_source_fingerprint'}
    # GH #2193 (2026-12-21): Module P's fresh / dry answer, ag_p09_1, read into the
    # condition_native column.  Read only by _harvest_block and the crop callers above.
    added|={'P_CONDITION_NATIVE','p_condition_labels','_native_conditions','_condition_word'}
```

Checked earlier at `17fc3692f`: #2235's mirror head `fc15025b2` was merged into this branch without committing and resolved this way.  Then `test_gh1190_selected_farm_carrier.py`, the four #2031 / #2184 / #2016 test files and this PR's #2193 / #2195 / #2214 / #1724 tests ran: 208 passed.  `sweep/framework-small-20261221` (`c6ec464b2`) has the same conflict, with the same resolution.

## Residual (not in this PR)

- #2203: the raw "finished?" status is not served on rows without a quantity.  The 8 Niger 2021-22 lines that answer code 3 "Récolte nulle" with a positive quantity are served as recorded and not distinguished.
- #2214:
  - `s7bq09b`, the purchase unit, is not served; 5 `(i, input)` groups sum mixed units.
  - Mali 2014-15 still copies its `s2d` household answer onto each plot row of the type recording a positive quantity (zeros no longer, round 2b), so its `Quantity_purchased` is not summable over plots.  No Farm-level row as in 2017-18.
  - In 2017-18, s7d and s7b disagree on use.  Of 11,968 `(i, input)` pairs with a positive plot quantity, s7b answers "not used" for 1,663 and nothing for 53.  Those pairs' purchase was not asked, and 1,714 of them get no Farm-level row.
    - The other 2 are `EACI17_649004`'s DAP and Herbicide.  That household answers `s7bq02` Non and `s7bq08` Oui, with amounts; they are served True as recorded.
  - Burkina Faso and Mali EHCVM `s16bq09c` are unread.  By ruling (2026-12-21) they go in a follow-up PR from this lane, drafted after this one opens.
- #2195: the 2016-17 `ag_p09a` 999999 is owned by `sweep/missing-code-decisions-20261221`.  The combined run passes.
- #2193: by ruling, a blank answer, a not-applicable answer and a wave that did not ask are all NA.  The waves that did not ask are documented in `Malawi/_/CONTENTS.org`.

Open choices and their rulings are listed in `.coder/ledger/sweep-agw-ehcvm-malawi-20261221.md` §6.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
````

# Prior-Art Ledger — missing-code decisions (GH #2059, #2060, #2062, #2161)

> Per-task ledger (from `TEMPLATE.md`).  Lane brief:
> `sue-compute/tasks/lane-missing-code-decisions-20261221.md`; common brief
> `lane-country-common-20261220.md`.  Branch
> `sweep/missing-code-decisions-20261221`, base GitHub development `ca9424412`.

**Search tier used:** ripgrep + git floor.  The gitnexus MCP server did not
connect this session (connection closed), so `rg` call-site sweeps stand in
for `gitnexus_impact`, and `gh` (read-only) for the github server.

## §1 Task, restated
Four maintainer rulings (2026-12-21) turn served, unlabelled code-shaped
values into missing at the read, through tier-B decisions in
`countries/{C}/_/missing_codes.yml`.  Each decision is keyed on a SOURCE
(file, variable), not on a served table, so one decision reaches every table
that reads that variable.  #2059: Burkina Faso EMC 2014 `pm4`/`pm5` =
9,999,999.  #2060: Niger ECVMA asset purchase/resale all-nine amounts, only
in pairs.  #2062: EHCVM Section 12 `s12q08`/`s12q09` = 9,999 in Benin 2021-22,
Burkina Faso 2021-22, Niger 2018-19.  #2161: every non-age row of the #1983
census queue (`1983-missing-codes-census/tierb_queue.json`, 230 rows), traced
to its source variable; an identifier, a computed value, a labelled code, or
a candidate that cannot be traced to one variable is listed, not decoded.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `load_decisions` | `lsms_library/missing_codes.py` | parses and refuses curated tier-B/C decisions (evidence kinds, labelled codes, `when:`, `pair:`, `value_labels`) | yes (`tests/test_missing_codes.py`, `test_gh1983_review_fixes.py`) | reuse, unedited |
| `decode` / `_when_hits` | `lsms_library/missing_codes.py` | masks codes; every `when:` is evaluated on the frame before any mask, so two symmetric `when:` decisions decode a pair together | yes | reuse (expresses #2060's "paired" with no extension) |
| `apply_on_read` | `lsms_library/missing_codes.py`, called in `local_tools.get_dataframe` | the read-time decode | yes | reuse |
| `config_hash_parts` | `lsms_library/missing_codes.py` | folds the curated file into `Wave._input_hash` by name | yes | reuse: only edited countries' hashes move |
| `niger._na_exact`, `QTY_SENTINELS`, `VALUE_SENTINELS` | `countries/Niger/_/niger.py`, wave scripts | per-script sentinel NA for crop/input quantities (GH #865) | yes | left alone; a decision on a variable a script already NAs changes nothing served |
| census queue | `sue-compute/scripts/tierb_queue.py` + `scripts-mcd/queue_filter.py` | first stage (2,568 candidates) + the s10.8 filter (max-or-≥999, or negative) | re-run here | reuse; the second stage is rebuilt in `queue_filter.py` |

## §3 Definitions & conventions in force
- Tier B: a code adjudicated by hand, with evidence, decoded at the read
  (CLAUDE.md "Missing-value codes in source files"; `docs/guide/missing-codes.md`).
- Evidence kinds are a closed set (`questionnaire`, `documentation`,
  `field-maximum`, `storage-width`, `mass-point`, `impossible`, `issue`); a
  maintainer ruling is recorded as `kind: issue` with the ruling in the
  locator.  No new kind is added: `load_decisions` is in every build
  fingerprint, so editing it is a corpus-wide cold re-warm.
- A code matches in the column's own precision (float32 rule).
- Native access: `get_dataframe(fn, missing_codes=False)`.

## §4 Invariants & assumptions
- A decision names a variable that exists in its file
  (`test_every_curated_decision_names_a_variable_of_its_file`, requires_s3).
- A labelled code may not be curated (tier A owns it); a label read of a
  variable whose code is nowhere a number needs `value_labels`.
- The shipped-decision count is pinned
  (`test_every_curated_decision_names_a_file_the_library_can_fetch`).
- Ages are out of scope by ruling (#2161: "Ages 97-99 are EXCLUDED and stay
  served").  This lane reads "age" as any served `Age` / `Age_months`
  column, including asset ages (see §6 H).

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| paired decode (#2060) | reuse `when:` twice | `decode` reads `when:` on the raw frame before masking |
| ruling evidence | reuse `kind: issue` | no new kind; see §3 |

## §6 Open questions for the human

The fourteen items this lane raised were all ruled by the maintainer on
2026-12-21 (two relays); what each ruling settled and where it was
implemented is below.  The items still open follow the list.

### Rulings of 2026-12-21, as implemented (commits after `1f07913fc`)

1. **Burkina `pm2` = 999 (rank 12):** #2161 governs, overriding #2059's "leave
   `pm3`/`pm2` alone" for `pm2`.  Decoded (`2bcbc087a`); `pm3` untouched.
2. **Benin / CIV crop dispositions:** decode them and refuse partial totals.
   Decisions restored (Benin `s16dq05a`; CIV `s16dq02a`, `s16dq05a`, `s16dq13a`)
   plus Benin `s16dq02a` = 9,999 (the variable's maximum, 1 cell: grappe 139,
   menage 5, crop 56 `Ananas`, Kg, beside `s16dq05a` = 9,999 Tonne; the operand
   that made the first decode serve 9,999 Kg for 139005).  `ehcvm.harvest_totals`
   refuses a pair with a decoded operand and counts it in `attrs`
   (`06d3a9ccc`).  Measured below (§7).
3. **Ethiopia work dummies:** a blank answer serves NA; False only where a gate
   or screen question says no such work, checked wave by wave.  ESS W1-W3 have
   no per-activity gate (`hh_s4q01` is the age-7 eligibility mark, `hh_s4q09`
   asks about 12-month employment), so False is hours == 0 alone; `_dummy`
   takes an explicit NA path (`428dd4944`).  W4-W5 ask a per-activity screen
   (`s4q05`, `s4q08`, `s4q12`; 1 yes, 2 no), so False is its "no" alone; the
   screen used to be read through `_yesno_bool`, which serves a blank as
   False, and now through `_yesno_bool_col` (`4f4b75c0f`; the shared
   `_yesno_bool`, 5 call sites, is untouched).  The dummies are `boolean`
   (nullable) in every wave.  Counts in §7.  The W4-W5 reading was confirmed
   by the maintainer on 2026-12-21 (second-round relay; open item G).
4. **Nigeria `s8q4`:** the 2010-11 non-food script reads through `../Data/`
   and the 999 decision ships (`c5cee923b`).
5. **Elevations** (Ethiopia `PlotElevation`, Tanzania `HouseholdElevation`):
   not decoded; exceptions in #2161's residual.
6. **EthiopiaRHS `LivestockIncome` 999:** exception, confirmed.
7. **Uganda `CEB07` = 999:** decoded (`f7704b042`); baseline fixture
   regenerated as its own last commit (`8012e0484`; three entries move, §7).
8. **GhanaLSS `Occupation` 99:** exception, confirmed.
9. **New maxima** (Ethiopia 98 in `assets` and `SB_hrs`; Niger 98 and 998):
   "left to tier C".  Read as: no decision decodes them, and they are
   exceptions in #2161's residual.  No `tier: C` entry was added (no shipped
   file has one; a tier-C entry would count and warn, which the ruling did not
   ask for) -- see open item C below.
10. **Values that read as real:** the in-range ones are reversed (Panama 999 g;
    GhanaLSS 2016-17 `g7price` prices and grams) and served as recorded; GhanaLSS
    1987-88 `EARN` 7,777 and Ethiopia W1 `Weight` 97 stay decoded
    (`b635d4179`).  `missing_codes.yml` has no record for "not decoded" (a
    decision is a code to decode, tier B or C), so the reversed cells are
    exceptions in #2161's residual, with their peers' ranges in CONTENTS.
    GhanaLSS's peers are also in a comment in its decision file.  Panama's only
    decision was this one, so Panama has no decision file at head and its
    peers are in CONTENTS only: a comment-only file would move every Panama
    hash, since the decision files are hashed into `Wave._input_hash`.
11. **GhanaLSS non-food partial sum:** accepted as recorded.
12. **Mali `derivations.yml`:** the assumption now says 999998 is decoded
    upstream by tier B, citing the decision (`922c4118b`); 0 hashes (§7).
13. **Native derivation inputs:** accepted; `derivation_inputs` stays native.
14. **Flags that follow a decoded quantity:** accepted.
- **#2061** (Guatemala `p14a05`): decoded here; "Resolves #2061" in the PR body.

### Still open (new observations from implementing the rulings)

A. **Uganda `CEB07` 999 reads as a real value.**  Both cells are item 124,
   unit 85, quantity 3, so 333 a unit; other households' purchases of the
   same item and unit run 350-500 in 2018-19 (p10-p90, median 500, 321 rows)
   and 330-500 in 2019-20 (333 rows).  By item 10's rule it would be served.
   Decoded as ruled (the last commit, so it reverts alone).
B. **Nigeria `s8q4` 999 also reads as real.**  Item 312: 1,019 other positive
   amounts, 5-12,000 naira, median 350, 20% at 999 or more.  Decoded as ruled.
C. **Item 9 "left to tier C":** no tier-C entry added (see above).  If the
   maintainer wants them counted and warned, that is one `tier: C` entry per
   variable.
D. **`attrs` counts of refused totals do not reach the Country API.**
   `harvest_totals` / `derive_hh_crop_harvest_total` carry
   `harvest_from_dispositions_refused` in `attrs`, and the wave parquet keeps
   it, but the country concat drops it (the pandas `attrs` rule), so
   `Country(...).crop_production().attrs` has no count.  The counts are stated
   in each country's `derivations.yml` assumption and CONTENTS.  The existing
   route to `attrs['derivations']` is a registry deletion entry (`rows: 0`, an
   `inputs` callable returning the refused pairs); offered, not built.
E. **Nigeria's other three non-food waves** still read their sources through
   countries-root paths (guarded by `_DECLARED_NONFOOD_SOURCES`); no decision is
   shipped on those files, so nothing is lost today, but a future decision
   there would not reach them.
F. **EthiopiaRHS 1997 `anthropometry.Age_months` = 999** (queue rank 78, 5
   cells).  Ruled 2026-12-21: decode it, on the premise that 999 months is not
   a possible age for the children measured.  **Not implemented: the premise
   does not hold, and a re-ruling is requested.**  This lane's earlier
   sentence here ("on a child-anthropometry table it reads as a code") was
   written before the cells were traced to their source, and it was wrong;
   the ruling was made on it.  Traced on the node (`scripts-mcd/erh_age.py`,
   `scripts-mcd/erh2.log`):
   - The 1997 slice reads `age4` of `1997/Data/Anthropometry_R1-R4.tab`, age
     in YEARS; the `anthropometry` hook in `_/ethiopiarhs.py` multiplies it
     by 12.  The five cells are `age4` = 83.25.  `age4` holds no 999 (max
     104.54, served `Age_months` 1,254.5).
   - The file measures every age: 4,771 of 9,397 `age4` values are 18 or
     more (median 18.25).
   - The five people (households 7_86, 14_75, 14_118, 15_70, 17_2) are
     79.96-80.00 in round 1, 80.50-80.75 in round 2 and 80.92-81.00 in round
     3, with adult heights and weights (149-173 cm, 45-71 kg, rounds 3-4).
   - A decision on `age4` code 999 would match no cell; a decision on 83.25
     would blank five real ages and leave their neighbours (83.17, 83.29,
     83.33).
   Recorded in `EthiopiaRHS/_/CONTENTS.org` (`d81bbf2a3`).  If the re-ruling
   keeps it served, it belongs with the computed rows of #2161's residual
   (the served value is the library's `age4 x 12`, not a read code).
G. **Ethiopia W4-W5 (item 3): ruled 2026-12-21, confirmed as built** (a
   blank screen answer serves NA, not False); recorded in Ethiopia CONTENTS
   (`3655f0a31`).  Closed.  What follows is the note that asked for it.
   **Ethiopia W4-W5 (item 3) is this lane's reading, in its own commit.**
   The relay's example was a blank hours answer (W1-W3).  W4-W5 have no hours
   question behind the dummy: they read a per-activity screen, whose blank was
   served False.  Reading item 3's "False only where a gate or screen question
   says no such work" as covering that screen, `4f4b75c0f` serves the blank
   NA: 6,334 cells per activity in 2018-19 and 3,668 in 2021-22, about 30,000
   in all, False -> NA.  It reverts alone (its test edits are in the same
   commit; `git revert 4f4b75c0f` applies cleanly on `77151c9f0`, checked by
   a three-way merge in the scratch clone) if the ruling meant hours only.
H. **Asset ages are kept under this lane's reading of "age"** (§4), not by a
   ruling that names them.  Ten queue rows are `assets.Age` (years of
   possession): 99 in nine country-waves (ranks 30, 33, 51, 54, 68, 92, 93,
   104, 119) and -1 in Burkina Faso 2021-22 (rank 202, kept as unresolved by
   GH #2058).  The census line, the PR body and #2161's narrowed body counted
   them as `household_roster` rows until this correction (19 are, 10 are
   not).  A 99-year possession may be a code; a decision is wanted.

## §7 Work log
- 2026-12-21: #2059 committed (`9151fe966`), #2060 (`72ad6f93f`), #2062
  (`17e8c651b`).

- 2026-12-21: #2161 committed per country (`885e51715` .. `5c08fd2b1`), then the
  measured fix-forwards: test neighbour (`af5d288b3`), disposition and `s8q4`
  withdrawal (`3b971c60f`), Ethiopia dummy wording (`bdf407299`), non-food pins
  (`a275bf176`), CONTENTS placement (`0fcb17e40`), re-pinned records
  (`902db779d`), CONTENTS notes (`68d4ef2f0`).
- The shipped-decision count pin (`test_gh1983_review_fixes.py`) moves 30 -> 44
  (#2059/#2060/#2062) -> 151 (#2161: 107 new decisions, and the Niger P2
  `ms13q03a` entry made unconditional) -> 155 (the rulings of the two relays:
  Burkina `pm2`, Benin `s16dq05a` and `s16dq02a`, CIV `s16dq02a` / `s16dq05a`
  / `s16dq13a`, Nigeria `s8q4`, Uganda `CEB07` x2 added; Panama and GhanaLSS
  `g7price` x4 removed).  It FAILS at the per-country #2161 commits between
  `885e51715` and `49d312398` (it was updated with Tanzania, Guyana and
  GhanaSPS); only the head is meant to pass.
- 2026-12-21, after the two relays (on `1f07913fc`, no rebase): `2bcbc087a`
  Burkina `pm2`; `b635d4179` Panama / `g7price` served as recorded; `922c4118b`
  Mali `derivations.yml` text; `c5cee923b` Nigeria `../Data/` and `s8q4`;
  `428dd4944` Ethiopia W1-W3 dummies; `06d3a9ccc` Benin / CIV dispositions and
  the refusal; `f7704b042` Uganda `CEB07`; `bdc5d4a80` CONTENTS exceptions;
  `e7fc31659` the Nigeria 2010-11 digest re-pin; `19967df99` CIV pins;
  `68e3cf905` #2061 tests; `5833b0f44` Benin / CIV `derivations.yml` and
  CONTENTS; `cb348872b` Benin marking test; `4f4b75c0f` Ethiopia W4-W5
  dummies; `8012e0484` Uganda baseline fixture (its own commit, so it reverts
  with `f7704b042` alone); then, from the full suite, `8a4e8f4f4` the Nigeria
  2010Q3 non-food total pin and `8b9ee3507` the Benin `derivations.yml` repair
  (below).  Reverting `8012e0484` and then `f7704b042` on the head applies
  cleanly (three-way merges in the scratch clone): 5 files, the count pin back
  to 153, the manifest without the two entries, and the fixture and Uganda's
  CONTENTS as they were before `f7704b042`.

### Decisions shipped (head)

| | Benin | Burkina | CIV | Ethiopia | GhanaLSS | GhanaSPS | Guatemala | GNB | Guyana | Malawi | Mali | Niger | Nigeria | Panama | Senegal | S. Africa | Tajikistan | Tanzania | Togo | Uganda |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| #2161 | 5 | 6 | 7 | 12 | 4 | 2 | 1 | 1 | 2 | 20 | 5 | 19 (+1 edited) | 11 | 0 | 4 | 1 | 1 | 2 | 2 | 6 |
| #2059/60/62 | 2 | 6 | | | | | | | | | | 6 | | | | | | | | |

Overlap: queue ranks 1, 2, 3, 5 are #2060's pairs; 8 and 15 are #2059's;
137, 140, 156, 183, 196, 214 are #2062's.  Rank 6 (Guatemala `p14a05`) is #2061's
cell, decoded here under #2161.

### Census (s10.8 filter; `out/mcd-cen-base`, `out/mcd-cen-head3`)
- Base `ca9424412`: 2,522 candidates, 233 kept = the 230 queue rows exactly, plus
  Burkina `plot_inputs.s16bq07a` 9,999 and Senegal `s16bq07a` (both decoded
  here by the `s16bq07a` decisions) and Mali `plot_labor.PersonDays` 2018-19 999
  (a sum; exception).
- Head `8012e0484` (every country from the arm its hashes license, §7 hash
  probe): 2,393 candidates, 110 kept.  Of the 230 queue rows 127 are gone and
  103 remain: the 29 `Age` rows (19 `household_roster`, 10 `assets`), EthiopiaRHS
  `Age_months` 999 (rank 78: an age of 83.25 years, ruled decode on a false
  premise, re-ruling requested; §6 open item F) and 73 non-age exceptions, each
  listed with its reason in the narrowed #2161 body (§8).  The 7 kept rows outside the queue are Mali 2018-19
  `plot_labor.PersonDays` 999 (a sum, kept at base too) and the six values that
  became a column maximum once the code above them was decoded (§6 item 9:
  Ethiopia `SB_hrs` 98 in 2013-14 and 2015-16, Ethiopia `assets.Quantity` 98 in
  2013-14 and 2015-16, Niger `as03bq05` 98 and `plot_inputs.Quantity` 998,
  2011-12).
- Against the census at `1f07913fc` (114 kept): 7 rows go (Burkina `pm2`,
  Benin and CIV dispositions, Nigeria `s8q4`, Uganda `CEB07` x2) and 3 return
  (Panama 999 g, GhanaLSS 2016-17 `community_prices` `Price` and
  `NumberOfUnits`, served as recorded by item 10).

### Measured, cold, base `mcd-base3` vs head arms (private roots)
Arms: `h-nonisa` (`aae636950`), `h-isa` (`e5aec9175`), `h-tg` (`203bd91c1`),
`h-gh` (`5c08fd2b1`), `h2` (`f7704b042`; Panama, GhanaLSS, Benin, CIV, Burkina,
Uganda) and `h3` (head `8012e0484`; Ethiopia, Nigeria and the EHCVM countries
not in `h2`: Mali, Niger, Senegal, Guinea-Bissau, Togo).  The hash probe
licenses each arm for the countries taken from it: none of their hashes moves
between the arm's commit and the head (§7 hash probe).  Mali, Niger, Senegal,
Guinea-Bissau and Togo rebuilt at head give the same compare as their
`h-isa` / `h-tg` builds, row for row, and `h3` Nigeria the same as `h2`.
Every other table of each country is frame-equal; every changed column's code
cells go to NA with no code -> other value, except where noted.  "code cells"
= cells holding a ruled code that are NA at head, plus rows dropped while
holding one.

| country | arm | tables equal / built | changed tables: code cells -> NA (rows dropped) | other cells moved |
|---|---|---|---|---|
| Benin | mcd-cmp-g | 18 / 22 | assets 88; crop_production 2; plot_inputs 5; plot_labor 1 |  |
| Burkina_Faso | mcd-cmp-h | 22 / 24 | assets 1107; plot_inputs 12 |  |
| CotedIvoire | mcd-cmp-g | 20 / 21 | crop_production 33 (2) | crop_production: Derivation 6 |
| Ethiopia | mcd-cmp-i | 21 / 24 | anthropometry 4; assets 16 (16); people_last7days 17 | people_last7days: SOB_work 23277, farm_work 23247, wage_work 23266 |
| GhanaLSS | mcd-cmp-h | 18 / 21 | labor 1; nonfood_expenditures 8 (8); plot_features 1 | nonfood_expenditures: Expenditure 1 |
| GhanaSPS | mcd-cmp-e | 11 / 13 | food_acquired 2 (1); food_quantities 0 (1) |  |
| Guatemala | mcd-cmp-e | 10 / 11 | assets 138 |  |
| Guinea-Bissau | mcd-cmp-i | 21 / 22 | crop_production 3 |  |
| Guyana | mcd-cmp-e | 7 / 8 | assets 2 |  |
| Malawi | mcd-cmp-d | 17 / 25 | assets 51; crop_production 5; food_acquired 13 (8); food_expenditures 12 (12); food_prices 2 (5); food_quantities 0 (1); livestock 5; plot_inputs 4 (2) | food_prices: Price 281; food_quantities: Quantity 288; plot_inputs: Received_as_gift 1, Unit_received_as_gift 1 |
| Mali | mcd-cmp-i | 21 / 23 | community_prices 4 (4); crop_production 13 |  |
| Niger | mcd-cmp-i | 15 / 24 | assets 123; community_prices 32; crop_production 42; cultivation_records 4; farm_cost_operands 1; food_acquired 2; food_prices 0 (1); food_quantities 0 (1); plot_inputs 64 (7) | crop_production: Derivation 1; food_prices: Price 1; food_quantities: Quantity 1 |
| Nigeria | mcd-cmp-i | 17 / 24 | anthropometry 1; assets 1; food_acquired 10 (4); food_prices 0 (6); food_quantities 0 (10); nonfood_expenditures 1 (1); plot_inputs 34 | food_prices: Price 1271; food_quantities: Quantity 1296; plot_inputs: Purchased 10 |
| Panama | mcd-cmp-g | 5 / 5 |  |  |
| Senegal | mcd-cmp-i | 20 / 22 | crop_production 9; plot_inputs 25 |  |
| South Africa | mcd-cmp-e | 8 / 9 | assets 9 (9) |  |
| Tajikistan | mcd-cmp-e | 9 / 10 | housing 3 |  |
| Tanzania | mcd-cmp-d | 22 / 26 | anthropometry 1; food_acquired 1; food_expenditures 1 (1); food_prices 0 (1) |  |
| Togo | mcd-cmp-i | 20 / 22 | assets 1; nonfood_expenditures 1 |  |
| Uganda | mcd-cmp-h | 22 / 27 | food_acquired 2; food_expenditures 2 (2); food_prices 0 (2); nonfood_expenditures 1 (1); plot_labor 9 (1) |  |

Notes on the "other cells moved" column, each traced:
- Derived kilograms: Malawi `food_prices` / `food_quantities` (281 / 288 rows)
  and Nigeria (1,271 / 1,296), Niger `Tourteaux d'arachide` 1.587 -> 0.588 kg:
  the decoded food rows were evidence for the price-ratio kg inference.
  Panama and GhanaLSS `community_prices` are back to base (item 10): every
  Panama table and every GhanaLSS `community_prices` cell is frame-equal.
- GhanaLSS non-food: the one partial sum of §6 item 11.
- Ethiopia dummies: §6 item 3; the other cells are the work dummies, True /
  False / NA per activity and wave in `Ethiopia/_/CONTENTS.org`, measured cold
  (`out/mcd-eth4/eth.txt`): W1-W3 NA equals blank or decoded hours, W4-W5 NA
  equals the screen's blanks (6,334 per activity in 2018-19, 3,668 in 2021-22)
  and False equals its code 2 (16,332 / 21,446 / 21,177 and 14,134 / 17,598 /
  17,373).  The same counts on the head merged with PR #2235 (`c0f859afe`,
  merged cleanly in a step clone, `out/mcd-eth3`), through
  `Country('Ethiopia').people_last7days()`.  `boolean` in every wave.
- Nigeria `Purchased`, Malawi gift flags, CIV and Niger `Derivation`: §6
  item 14.
- Benin / CIV harvest totals (item 2, `scripts-mcd/disp_meas.py`,
  `out/mcd-dm1/disp.json`): Benin 2 records with a decoded operand
  (`E2_139005` `Ananas`, `E2_503124` `Maïs en grain`), 0 pairs refused, 5,237
  derived rows at base and head.  CIV 9 records (`s16dq02a` 1, `s16dq05a` 3,
  `s16dq13a` 6), 3 pairs refused, all on a single s16c row (`E2_439011` crop 4
  Maïs, `E2_996003` crop 47 Igname, `E2_996008` crop 55), 8,932 -> 8,930
  derived rows; the base's two 9,999 totals (`E2_1006012` Rubber,
  `E2_703007` Coton) are not derived at head, no derived total exists at head
  that base lacks, and served `Quantity` == 9,999 goes 8 -> 0.  The counts
  ride on `harvest_totals`' return and the wave parquet, not on the Country
  API frame (§6 open item D).
- Nigeria 2010-11 non-food: exactly one row goes, 2010Q3 household 260004
  item 312 `Water` 999; the `../Data/` read moves nothing else (every other
  Nigeria table compares as before the change).
- Uganda `CEB07`: `food_acquired.Expenditure` 2 cells (2018-19 household
  1053003001, 2019-20 household 1133001209; Eggs, `Number of Units
  (General)`, quantity 3) go to NA; `food_expenditures` and `food_prices` lose
  those 2 rows; `food_quantities` and `nutrition` are frame-equal.
- Totals: e.g. Niger `assets.Value` 49.43e9 -> 25.23e9; Burkina `assets.Value`
  34.23e9 -> 31.17e9; Guatemala `assets.Value` 192.7e6 -> 54.7e6; Malawi
  2016-17 harvest 1,871,058 -> 870,060; Malawi `livestock.HeadCount` 641,729 ->
  540,731.  Positive diffs are the negative codes (Malawi `-5`: +5).
- Reconciliation (`reconcile.py`): for every decoded (country, table, column,
  code) the census cells equal the head's code -> NA plus dropped rows holding
  the code, except the listed exceptions and derived tables.

### Hash probe (`out/mcd-hp3/cmp.txt`; `scripts-ugr/hashprobe.py`, one worktree per commit)
- Base `ca9424412` vs head `8012e0484`: `table` 389 of 559, `wave` 1,755 of
  2,345, all and only the 19 countries with a decision or script change (every
  table and wave of each; Panama is back to base); `build_transforms_fingerprint`
  0 of 45; `framework_imports_fingerprint` 0 of 38.
- `8012e0484` vs `8b9ee3507` (the Nigeria non-food pin and the Benin
  `derivations.yml` repair; `out/mcd-hp4/cmp.txt`): 0 of 559, 0 of 2,345, 0 of
  45, 0 of 38.  Base vs `8b9ee3507` is the same 389 / 1,755 / 0 / 0.  After
  `8b9ee3507` only `77151c9f0` touches the library tree, and only two
  `CONTENTS.org` files (GhanaLSS, Senegal), which are not build inputs: the
  probe already measured that: `h2` (`f7704b042`) -> `8012e0484` edits the
  CONTENTS of Benin, CIV, Ethiopia, GhanaLSS, Niger and Tanzania and moved
  Ethiopia alone (its `ethiopia.py`).  The other later commits touch only this ledger.
- `8012e0484` vs `d81bbf2a3` (after the CONTENTS move and the two CONTENTS
  entries of the second relay; `out/mcd-hp5/cmp.txt`): 0 of 559, 0 of 2,345,
  0 of 45, 0 of 38, EthiopiaRHS included (no decision is written for it; its
  CONTENTS is not a build input).  Base vs `d81bbf2a3`: the same 389 / 1,755 /
  0 / 0, the same 19 countries.
- `1f07913fc` (before the two relays) vs head: Benin, Burkina, CIV, Ethiopia,
  GhanaLSS, Nigeria, Panama, Uganda only (174 tables, 1,015 waves).  The
  `ehcvm.py` edit moves no hash of the other EHCVM countries (Mali, Niger,
  Senegal, Guinea-Bissau, Togo): 0 tables, 0 waves, 0 framework fingerprints.
- Mali `derivations.yml` text alone (`b635d4179` -> `922c4118b`): 0 / 0 / 0 / 0.
- Nigeria item 4 alone (`922c4118b` -> `c5cee923b`): Nigeria only, 25 tables
  and 250 waves; 0 btf, 0 fwimp.
- The `country.py` digest re-pin alone (`bdc5d4a80` -> `e7fc31659`): 0 / 0 / 0
  / 0 (`_nigeria_w5_nonfood_answer` is under `_serve_with_proven_empty_visits`,
  an excluded callable).
- Positive control (a comment appended to Albania's tier-A file at head):
  Albania 11 tables and 66 waves, nothing else.
- Arm licences: each arm's build SHA vs head, read for the countries the
  census takes from that arm: `aae636950` (Tajikistan, South Africa,
  Guatemala), `203bd91c1` (Guyana), `5c08fd2b1` (GhanaSPS), `e5aec9175`
  (Malawi, Tanzania) and `f7704b042` (Panama, GhanaLSS, Benin, CIV, Burkina,
  Uganda, Nigeria) all move 0 hashes of those countries; `f7704b042` -> head
  moves Ethiopia only (25 tables, 125 waves), which `h3` rebuilt.

### Tests
- `tests/test_gh2161_census_code_values.py`: the shipped #2161 decisions equal a
  manifest of (country, file, variable, {code: held count}); each is tier B,
  missing, cites the ruling; none cites an Age row of the queue (the no-age
  test); a synthetic decode per country (config tier); held-file counts per
  country (`requires_s3`).  The no-age test is a proxy: it checks that no #2161
  decision cites an Age row of the queue.  The direct evidence that no age is
  decoded is measured: `household_roster` (and `household_characteristics`) is
  frame-equal base vs head in all 19 edited countries that have one (Panama
  has none), and the 30 Age rows of the queue all remain in the head census.
- Lane files at `af5d288b3` (`mcd-t3`): 171 passed.  Every test file naming a decoded
  variable, plus the non-food and Tanzania food totals (`mcd-t4`, 81 files):
  2,051 passed, 23 failed, all records the decodes move; re-pinned in
  `902db779d` (`mcd-t5`: 338 passed in those 11 files).
- Every test file whose name names an edited country, EHCVM, assets, community
  prices, non-food or missing codes, with the t4 list and the Uganda baseline
  tests (`mcd-t6`, 546 files, at `68d4ef2f0`): 12,050 passed, 24 skipped, 5
  failed, all in `test_niger_ecvma_food.py` and all the ms13q03a record of §6
  item 12 (#1997's known-unit 999); re-pinned in `94c40faa4` (`mcd-t7`, cold:
  42 passed).
- The merge of this branch (`94c40faa4`) with development `8034b77db`, built as
  an unpublished commit in the step's own clone (tree `3d5f3f2c0`), cold
  private root: the 41 test files development added or changed since the base,
  the issue test files and every test file this branch edits (`mcd-mrg2`, 58
  files): 1,681 passed, 4 skipped, 0 failed.
- Every other test file (`mcd-t8`, the 350 files not in t6, at `90cc5989f`,
  warm root): 13,823 passed, 946 skipped, 9 xfailed, 1 xpassed, 3 failed, all
  data pins the decodes move: Niger 2021-22 survey-kg screen rows judged
  (9,020 -> 9,019), GhanaSPS `food_quantities` kilograms and `unit` rung
  (1,438,671.82 -> 1,438,581.19; 281,085 -> 281,084), Panama 2008
  `food_prices` `kgprice` / `unitvalue` rows (483,661 -> 483,660).  Re-pinned
  in `f425c6609` (`mcd-t9`, those three files: 60 passed; on the merge with
  development `8034b77db`, `mcd-mrg3`: 60 passed).  With t6 this
  covers every `tests/test_*.py` (889 files).
- Mutants (`out/mcd-mut1/mutants.txt`): for each of the 20 countries, dropping
  its first #2161 decision fails the manifest test AND that country's synthetic
  decode; #2059 (code shifted by one), #2060 (`when:` removed) and #2062 (code
  shifted) each fail their issue's tests; a #2161 locator rewritten to cite an
  Age rank fails the no-age test.  Every control run passed.
- After the two relays, new and changed tests:
  `tests/test_gh2161_disposition_refusal.py` (synthetic refusal and `attrs`
  counts; Benin's two marked records, read built and native);
  `tests/test_gh2161_ethiopia_work_dummies.py` (W1-W3 hours and W4-W5 screen,
  synthetic and served against the source's counts);
  `tests/test_gh2061_guatemala_asset_value.py` (the decision, the held file,
  cold and warm `Country` and `Feature` assets); the #2161 manifest (155
  decisions), CIV 2021-22 sale and harvest-total pins (the oracle reads s16d
  natively and refuses a pair with a 9,999 operand: 8,930), the Nigeria W5
  non-food digest, `tests/fixtures/uganda_baseline.json`.
- Focused runs: `mcd-q1` at `f7704b042` (405 tests: 7 failed, the Nigeria
  digest pin and the CIV pins, re-pinned in `e7fc31659` / `19967df99`); `mcd-q2`
  at `68e3cf905` (116 passed).
- Mutants for the relays (`out/mcd-mut2`, `out/mcd-mut3`), every control
  passing and every mutant failing the named tests: the refusal disabled
  (3 tests, the CIV served oracle among them); CIV's `coded_operand` wiring
  removed (CIV served oracle); Benin's wiring set to False (both Benin marking
  tests); the W1-W3 `mask` path restored (2 synthetic tests); the W4-W5
  screen read through `_yesno_bool` again (the W4-W5 synthetic test, and the
  served W4-W5 test, cold); Burkina `pm2` dropped (3 tests); Panama's and
  GhanaLSS's `g7price` decisions restored (manifest); Nigeria's `../Data/`
  path reverted for one source (3 source tests); `s8q4` dropped (manifest);
  Guatemala's code shifted to 999,998 (the #2061 decision test); `CEB07`
  dropped (manifest).
- Full suite at head `8012e0484` (every `tests/test_*.py`, 892 files, split in
  two, `-n` 9 and 6, `--dist=loadfile`, BLAS pinned, a warm root assembled
  from the head arms' roots): tA (539 files, `-n` 9): 18 failed, 12,025 passed, 24 skipped
  (1 h 21 min); tB (353 files, `-n` 6): 13 failed, 14,079 passed, 693 skipped,
  9 xfailed, 1 xpassed (1 h 20 min).  The 31 failures were three things:
  - 27 were one defect of this branch.  `5833b0f44` inserted the Benin
    decoded-operand assumption between another assumption's `basis:` and its
    `evidence:` line, so that line became a duplicate `evidence:` key and
    Benin's `derivations.yml` stopped loading (yaml `ConstructorError`).  Every
    test that loads the registry failed (`test_derivations`, `test_sampling`'s
    strata-registry checks, `test_ehcvm_7day`, Benin's wave, panel-id, strata
    and community-price tests, `test_gh1562_coping_build`,
    `test_gh1045_parse_datetime`, `test_malawi_sale_basis`).  Repaired in
    `8b9ee3507`.  The focused runs and mutants after `5833b0f44` did not load
    the registry, so they missed it.  The cold measurements did not see it:
    Benin's head frames were built at `f7704b042`, before the break, and the
    file is not a build input.
  - 1 was a data pin the decodes move: `test_reshaping_moved_no_money[Nigeria]`,
    2010Q3 total 124,489,779.07 -> 124,488,780.07, exactly the decoded `s8q4`
    999.  Re-pinned in `8a4e8f4f4`.
  - 3 were subprocess timeouts under load (`test_gh1480_uganda_invariance_coverage`
    xdist transport, 90 s; `test_gh1275_malawi_assets`
    `test_default_make_and_warm_public_assets`;
    `test_gh1062_uganda_sibling_writes` income make backend).
  The 15 files holding the 31 failures, rerun at `8b9ee3507` (`out/mcd-tC`, the
  same assembled root): 1,265 passed, 1 skipped, 0 failed.  The three timed-out
  tests run alone (`-p no:cacheprovider -rs`): 7 passed, none skipped.
  At `24d4f68f1` (after the CONTENTS move; `out/mcd-tE`, the same root, `-rs`):
  the lane's 7 test files, `test_derivations`, `test_gh1983_review_fixes`,
  `test_missing_codes` and 7 tests selected because they open a GhanaLSS or
  Senegal CONTENTS file or sweep every country's (cache-hash invalidation,
  catalog, `test_ehcvm_7day`, `test_ghanalss_12b`, metric decimal comma,
  Senegal paquet, notes): 724 passed, 0 skipped, 0 failed, so
  the `@requires_s3` served tests ran.  A strict duplicate-key load of the
  22 YAML files the branch changes: 0 duplicates (`missing_codes.py` reads
  decision files with `yaml.safe_load`, which would keep the last of two
  keys silently, so this is checked here rather than by the loader).
- At `d81bbf2a3` (after the Ethiopia and EthiopiaRHS CONTENTS edits of the
  second relay; `out/mcd-tF`, the same root, `-rs`): the 20 test files that
  open a CONTENTS file and name Ethiopia (`rg -l CONTENTS tests | xargs rg -l
  Ethiopia`) plus the six all-country sweepers of the `mcd-tE` run: 1,809
  passed, 4 xfailed, 80 skipped, 0 failed.  All 80 skips are in
  `test_sample` (Nepal has no microdata, waves without both weights, no
  refreshment sample identified, 8 "no raw sample parquet" in that root).

### Merge-tree (`git merge-tree --write-tree <other> HEAD`, `scripts-mcd/mt_local.sh`, in a scratch bare clone from GitHub, `/local/job43405246/mcd-mt.git`)
Run at `8012e0484` (`scripts-mcd/mt3.txt`), `687f5b840` (`mt4`), `77151c9f0`
(`mt5`), `e03fba41c` (`mt6`) and `d81bbf2a3` (`mt7`, after the second relay);
the commits after `d81bbf2a3` touch only this ledger, a file no other branch
has.  GitHub development and the open PR heads are fetched from GitHub on each
run; the `sweep/*` branches (46 at `mt7`) from the origin mirror's
`refs/heads`; the branch tip fetched equals this worktree's HEAD.  At
`d81bbf2a3`:
- GitHub development `05f3ea86f` (fresh; `7b85e5e52` an hour earlier, `d84f5ee6d`
  at `mt6`): clean.  Its count pin is still `== 30`.
- PR #2235 (`c0f859afe`), #2233 (`137388b12`, merged into development),
  #2227 (`047ef6acf`, merged), #2225 (`f3f0f0f11`; `9216dd35f` at `mt6`),
  #2213 (`6e3ea2a68`): clean.  The merge with #2235 was also built in a step
  clone and measured (Ethiopia work dummies, §7).
- `sweep/agw-uganda-20261221` (`281fe4d21`): clean.
- `sweep/crop-kg-20261221` (`2c3105e3d`; `4c8b5c6b6` at `mt4`): conflicted at
  `687f5b840` in `GhanaLSS/_/CONTENTS.org` and `Senegal/_/CONTENTS.org`, where
  both branches appended an entry at the end of each file.  `77151c9f0` moved
  this branch's two entries above each file's last entry at base, text
  unchanged; clean since.  The EthiopiaRHS entry of `d81bbf2a3` is placed the
  same way.
- Every other `sweep/*` branch: clean, except three:
  - `sweep/followups-20261219` and `sweep/review-followups-20261219` conflict
    with development itself in the same five files (AGENTS.md, two metrology
    docs, `Uganda/_/CONTENTS.org`, `tests/test_metrology_reader.py`); against
    this branch's base `ca9424412` they conflict in the same five, with the
    same `Uganda/_/CONTENTS.org` hunk, so this branch adds no conflict there.
  - `sweep/agw-nigeria-niger-20261221` (`0a2c2d5c9` at `mt7`; `107c44110`,
    `2d42e020c` and `2fbf2c5fc` earlier; the same one line each time)
    conflicts in the shipped-decision count pin in
    `tests/test_gh1983_review_fixes.py`: that branch sets it to 34 (30 plus
    four Niger Section 1 decisions, GH #2187) and this one to 155.  Both bump
    the same literal.  By the coordinator's instruction (2026-12-21) this
    branch keeps 155 and the PR body says that whichever PR merges second sets
    the sum, 30 + that lane's additions + 125 (159 at today's 4); the
    coordinator applies it at merge.  The two branches' decisions do not
    overlap (different Niger files and variables; that branch's CIV edit is a
    comment and a corrected locator, no new decision), the other files both
    touch auto-merge, and this branch's #2161 manifest test selects only
    decisions that cite #2161, so that lane's decisions do not disturb it.

### Merged with GitHub development (step clones on the node; never published)
- `7b85e5e52` (`out/mcd-mg`): `git merge` of development into `d81bbf2a3`,
  rc 0, local merge commit `21ef621d8`; the pin line reads 155.  Lane tests
  (`scripts-mcd/tM.txt`: the lane's 7 files, `test_gh1983_review_fixes`,
  `test_derivations`, `test_missing_codes`, the Uganda invariance and cache
  coverage tests, CIV 2021-22, Nigeria non-food sources and schema), `-rs`, on
  a copy of the `mcd-tC` warm root: 446 passed, 44 skipped, 0 failed.  43
  skips are `test_uganda_invariance` ("Parquet not built": that root holds no
  Uganda parquets for those entries), so the Uganda fixture is checked on its
  own cold build below; 1 is `test_nonfood_expenditures_schema` "no pinned
  totals for GhanaLSS", a skip by design.
- `05f3ea86f` (`out/mcd-mg2`; development moved during the run, PR #2239,
  plot_labor for Mali and Niger): merge rc 0, local merge commit `06a279374`,
  pin 155.  The same list plus development's new plot_labor tests
  (`test_plot_labor_keys_ehcvm`, `test_gh2009_mali_ehcvm_plot_labor`,
  `test_plot_labor_derivations`): 535 passed, 44 skipped (the same 43 Uganda
  and 1 GhanaLSS), 0 failed.
- Uganda on the merged tree (`out/mcd-mgug`): development `7b85e5e52`
  re-pins `var/household_roster` in `tests/fixtures/uganda_baseline.json`
  (U14, GH #2068) and this branch re-pins the three `food_acquired` entries,
  so the merged fixture holds both.  A cold Uganda build of the merge
  `21ef621d8` in a fresh private root (620 s), then
  `check_uganda_invariance.py --complete`: 53/53 entries, 265/265 field
  comparisons, PASSED; `test_uganda_invariance` on that root: 53 passed, 0
  skipped.  (#2239, the later development, touches no Uganda file.)

## §8 Drafts (not posted)

### PR body

Title: Missing-value decisions: #2059, #2060, #2062, #2061 and the non-age rows of #2161

Resolves #2059.
Resolves #2060.
Resolves #2062.
Resolves #2061.
Addresses #2161 (the non-age rows; ages 97-99 stay open by ruling; the asset
ages and queue rank 78 await decisions).

Implements the maintainer's rulings of 2026-12-21 (the four issue rulings and
the two relays on ledger §6, items 1-14).  Most of it is tier-B decisions in
`countries/{C}/_/missing_codes.yml`, which the existing machinery decodes at
the read.  The shipped curated decisions go from 30 to 155, in 19 countries:
- #2059: Burkina Faso EMC 2014 `pm4` / `pm5` = 9,999,999.  Under the ruling
  that #2161 governs `pm2`, `pm2` = 999 is decoded too (40 cells); `pm3` is
  untouched.
- #2060: Niger ECVMA purchase and resale amounts at all nines, only in pairs
  (two symmetric `when:` decisions per wave).
- #2062: `s12q08` / `s12q09` = 9,999 in Benin 2021-22, Burkina Faso 2021-22 (both
  catalog entries) and Niger 2018-19.
- #2061: Guatemala `p14a05` = 999,999 (`assets.Value` 2000, 138 cells).
- #2161: every non-age row of the #1983 queue that traces to one source
  variable, plus the cells the rulings added: 112 decisions (111 new and one
  widened).  The rows not decoded are #2161's residual, each with a reason
  (ledger §8, narrowed #2161 body).

Library and script changes, each with its own ruling:
- `lsms_library/ehcvm.py` (`harvest_totals`, `derive_hh_crop_harvest_total`):
  a pair whose disposition operand was decoded gets no harvest total, and
  `attrs['harvest_from_dispositions_refused']` counts the refusals.  Only a
  dispositions frame that carries the new `coded_operand` column is affected;
  Benin's `2021-22/_/mapping.py` and CIV's `2021-22/_/crop_production.py` set
  it.  The count reaches the wave parquet, not `Country(...).attrs`; it is
  stated in each `derivations.yml` assumption and CONTENTS.
- `Ethiopia/_/ethiopia.py` `_dummy`: a blank answer serves the work dummy NA.
  W1-W3 recode from hours (no per-activity gate); W4-W5 read the per-activity
  screen (`s4q05`, `s4q08`, `s4q12`) through `_yesno_bool_col`, so a blank
  screen answer is NA, not False (confirmed by the maintainer, 2026-12-21).
  The shared `_yesno_bool` is untouched.  The dummies are `boolean` (nullable)
  in every wave.
- `Nigeria/2010-11/_/nonfood_expenditures.py` reads its sources through
  `../Data/`, so the decisions reach them; `country.py` re-pins that script's
  digest in the W5 non-food proof (one line).
- Panama 999 g and GhanaLSS 2016-17 `g7price` 999s read as real and are served
  as recorded (decisions removed; peers' ranges in CONTENTS).  GhanaLSS
  1987-88 `EARN` 7,777 and Ethiopia W1 `Weight` 97 stay decoded.  Uganda
  `CEB07` and Nigeria `s8q4` 999 are decoded by ruling although each reads as
  a real value against its peers (ledger §6 A and B).
- Mali `derivations.yml`: the tree-sale-window assumption now says 999998 is
  decoded upstream by tier B (text only).

Rulings accepted with no change beyond what the tests already pin: #2161
items 13 (derivation inputs stay native) and 14 (flags that follow a decoded
quantity).

Measured cold, base `ca9424412` against head, in private roots:
- In every table that reads a decoded variable, the ruled code cells go to NA
  and no code becomes another value.  Every other table of the 19 countries
  is frame-equal.  Each downstream movement is traced in ledger §7: derived
  kilograms in Malawi, Nigeria and Niger; the work dummies; one GhanaLSS
  non-food partial sum; the refused harvest totals.
- Benin / CIV harvest totals: Benin 2 records carry a decoded operand and 0
  pairs are refused (5,237 derived rows at base and head).  In CIV, 9 records
  carry one and 3 pairs are refused, all on a single s16c row (8,932 -> 8,930
  derived rows).  No new partial total is served, and served `Quantity` ==
  9,999 goes 8 -> 0.
- Ethiopia work dummies, True / False / NA per activity and wave: ledger §7.
  W1-W3 NA equals blank or decoded hours; W4-W5 NA equals the screen's
  blanks (6,334 per activity in 2018-19, 3,668 in 2021-22).
- Nigeria 2010-11 non-food: exactly one row goes (2010Q3, household 260004,
  item 312 `Water`, 999); every other Nigeria table is as before the path fix.
- Uganda: `food_acquired.Expenditure` 2 cells (one per wave, Eggs, 999) go to
  NA; `food_expenditures` and `food_prices` lose those 2 rows.
  `food_quantities` and `nutrition` are frame-equal.
- The census at head keeps 110 rows: the 29 `Age` rows (19 `household_roster`,
  10 `assets`; see #2161's narrowed body), EthiopiaRHS 1997
  `anthropometry.Age_months` 999 (5 cells; see below) and 73 non-age
  exceptions of the queue (each with
  its reason in #2161's narrowed body), the six values that became a column
  maximum once the code above them was decoded (left to tier C by ruling),
  and Mali 2018-19 `plot_labor.PersonDays` 999, a sum kept at base too.
- Hashes, base against `d81bbf2a3` (later commits change only the ledger):
  all and only the 19 countries move (389 of 559
  tables, 1,755 of 2,345 waves); 0 of 45 build-transform and 0 of 38
  framework fingerprints.  The `ehcvm.py` edit moves no hash of another
  EHCVM country.  Alone, the Mali text commit moves nothing, item 4 moves
  Nigeria only (25 tables, 250 waves) and the `country.py` digest line moves
  nothing; `8012e0484` against `d81bbf2a3` (CONTENTS only) moves nothing,
  EthiopiaRHS included.  Positive control (a comment in Albania's tier-A
  file): Albania only (11 tables, 66 waves).
- Tests: the full suite at `8012e0484`, split in two (539 and 353 files):
  26,104 passed, 31 failed.  27 failures were one defect of this branch (a
  split entry in Benin's `derivations.yml` stopped the registry loading),
  repaired in `8b9ee3507`; 1 was the Nigeria 2010Q3 non-food total, moved by
  exactly the decoded 999 and re-pinned; 3 were subprocess timeouts under load.
  The 15 files holding them, rerun at `8b9ee3507`: 1,265 passed, 0 failed.
  At `24d4f68f1`, the lane's files, the registry and count-pin tests and 7
  tests that open the GhanaLSS / Senegal CONTENTS or sweep every country's:
  724 passed, 0 skipped.  At `d81bbf2a3` (after the Ethiopia and EthiopiaRHS
  CONTENTS edits), the tests that open an Ethiopia or EthiopiaRHS CONTENTS
  plus those sweepers: 1,809 passed, 4 xfailed, 80 skipped (all in `test_sample`), 0 failed.  A strict duplicate-key load of the 22 changed
  YAML files: none.
  Mutants: each ruling's decision or code path, removed or reverted, fails its
  tests (ledger §7).

Uganda baseline fixture (`tests/fixtures/uganda_baseline.json`, its own last
commit): regenerated on a cold head root and diffed against the same
generator on the cold base root.  Exactly three of 53 entries move, each in
`content_hash` only (shape, columns and dtypes are equal), each the one 999
`Expenditure` per wave that the decode serves NA:
| entry | old `content_hash` | new `content_hash` |
|---|---|---|
| `2018-19/_/food_acquired.parquet` | `2e2de2e5eaf5506e8994c35500009f97c75d1ab17a0b81ecb67b4e4ada6d826d` | `917dae414e9a7939727393c7b9df688e233d7bde9b37d4b08436c2743bbff31d` |
| `2019-20/_/food_acquired.parquet` | `dbc65f26b38f3159da3ef7fbf5d4282623c10fcb1c4348fd904c25d5d7159598` | `e37c99c72bdb5ec9c0925eef868dfcd13838116220b190ec4eb8651797d08acb` |
| `var/food_acquired.parquet` | `9dd749050ac33d3b1734bf86402aa709c59feffc090d7e77a0e7f5e8c762879f` | `926c394275c139ae37458b73fbb9811de3168a00023dbdb86e8f9c65b873e120` |
`var/nutrition.parquet` does not move, so its `content_hash` and
`content_hash_variants` are unchanged.

Cache cost: a cold re-warm of the 19 countries' tables; nothing else.

Overridden records (quoted, not rewritten, in each CONTENTS): Niger R37 (a)
`as03eq08`, Section 2C, `as03dq04`, GH #1997 `ms13q03a`, GH #1088; Mali
`derivations.yml` 999998; Malawi asset, livestock and `-5` notes; #2059's
"leave `pm2` alone".

Not implemented, re-ruling requested: EthiopiaRHS 1997
`anthropometry.Age_months` = 999 (5 cells, #2161 queue rank 78).  It was ruled
decoded on the premise that 999 months is not a possible age for the children
measured.  It is an age: the source `age4` (`Anthropometry_R1-R4.tab`) is in
years, the library multiplies it by 12, and the five cells are `age4` = 83.25,
for five adults recorded at about 80, 80.5 and 81 in the three earlier rounds.
The file measures every age (4,771 of 9,397 `age4` values are 18 or more) and
holds no 999.  No decision is written; `EthiopiaRHS/_/CONTENTS.org` records it.

Count pin: `tests/test_gh1983_review_fixes.py` pins the number of shipped
curated decisions.  This branch sets it to 155 (30 at base, plus 125 here).
The Nigeria/Niger lane (`sweep/agw-nigeria-niger-20261221`) sets the same line
to 34 (30 plus 4 for #2187), and its count may rise.  The two branches conflict
in that one line only.  Whichever PR merges second sets the sum: 30 + that
lane's additions + 125 (159 at today's 4).  Against GitHub
development `05f3ea86f`, PR #2235 (`c0f859afe`), #2225, #2213,
`sweep/agw-uganda-20261221` and every other open sweep branch the merge is
clean, apart from two older branches that already conflict with development
in files this one does not change in those hunks.  Merged with development
(`7b85e5e52` and `05f3ea86f`, in step clones), the lane's tests pass (446 and 535 passed, 0 failed).
The auto-merged Uganda fixture (development's `household_roster` re-pin and
this branch's three `food_acquired` re-pins) matches a cold build of the
merge: 53/53 entries.

The gitnexus MCP server did not connect (CONNECTION_CLOSED); call sites were
swept with `rg`, and GitHub was read with `gh`.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

### Close comment, #2059

Done on `sweep/missing-code-decisions-20261221` (commit `9151fe966`), per the
2026-12-21 ruling: `pm4` and `pm5` of the EMC 2014 asset file decode exactly
9,999,999 (tier B; evidence: the ruling, the field maximum and the mass share).
Measured cold at the branch head: Burkina 2014 `assets.Value` 306 cells and
`Purchase Price` 186 cells go to NA; every other cell that moves in the table
is another ruling's code, and no code becomes another value.  `pm3` is
untouched.  Separately, #2161's ruling decodes the shorter code-shaped values
the census found in `pm4` / `pm5` (999,999, 9,999, 999), and, by the
maintainer's ruling of 2026-12-21 that #2161 governs `pm2`, overriding this
issue's "leave `pm3`/`pm2` alone" for `pm2`: `pm2` = 999 is decoded too
(commit `2bcbc087a`; 40 cells, `assets.Quantity` 2014; the next value below is
500).  `pm3` stays served.  Tests:
`tests/test_gh2059_burkina_emc_asset_amounts.py`.

### Close comment, #2061

Done on `sweep/missing-code-decisions-20261221` (commit `344e77d37`; tests
`68e3cf905`) under #2161's ruling of 2026-12-21: `Guatemala/_/missing_codes.yml` decodes `2000/Data/ECV17E14.DTA`
`p14a05` = 999,999 exactly (tier B, missing; evidence: the ruling, census rank
6 and the CONTENTS entry).  999,999 is below 2^24, so the float32 field stores
it exactly and no float32 alternate is listed; the 141 cells at 10,000 and the
10 at 100,000 are not touched.  Measured cold, base against head: Guatemala
`assets.Value` 138 cells go to NA, every row and the (household, item) key
stay, and every other table is frame-equal.  Tests
(`tests/test_gh2061_guatemala_asset_value.py`): the decision lists the exact
maximum only; the held file decodes the 138 and keeps 10,000 / 100,000; cold
and warm `Country('Guatemala').assets()` and `Feature('assets')(['Guatemala'])`
serve 37,995 rows, a unique key and no 999,999.

### Close comment, #2060

Done on `sweep/missing-code-decisions-20261221` (commit `72ad6f93f`), per the
2026-12-21 ruling: purchase and resale decode together, only where both fields
of a line carry the wave's code.  The format expresses the pair as two
symmetric `when:` decisions (each evaluated on the raw frame before any mask).
2011-12 `ms07q05` / `ms07q06` = 99,999,999: 42 lines, every one paired;
2014-15 `MS07Q05` / `MS07Q06` = 9,999,999,999: 2 lines.  Measured cold at the
branch head: Niger `assets` `Purchase Price` and `Value` 42 + 2 cells each go to
NA, and a one-sided code stays served (synthetic test).  Tests:
`tests/test_gh2060_niger_ecvma_asset_pairs.py`.

### Close comment, #2062

Done on `sweep/missing-code-decisions-20261221` (commit `17e8c651b`), per the
2026-12-21 ruling: `s12q08` / `s12q09` = 9,999 decode in Benin 2021-22, Burkina
Faso 2021-22 (both catalog entries) and Niger 2018-19, each field on its own.
Measured cold at the branch head: Benin `assets` `Purchase Price` 65 and
`Value` 23 cells; Burkina 2021-22 248 and 318; Niger 2018-19 7 and 5.  Every
other cell that moves in those tables is another ruling's code, and no code
becomes another value.  Tests:
`tests/test_gh2062_ehcvm_section12_amounts.py`.

### Narrowed #2161 body

Title: Decide ages 97-99 in household_roster, and asset ages of 99

Follow-up to #1983 and PR #2155.  The non-age rows of the tier-B queue were
decided on 2026-12-21 and are implemented on
`sweep/missing-code-decisions-20261221`: 127 of the 230 queue rows no longer
reach the census at that branch's head.  The other 103 are the 29 `Age` rows
(below: 19 in `household_roster`, 10 in `assets`), one row whose ruling awaits a re-ruling, and 73 non-age rows that stay served,
each an exception by ruling, with its reason (queue ranks in brackets):

- **Ruled decode, not implemented, re-ruling requested** (1): EthiopiaRHS
  1997 `anthropometry.Age_months` = 999 [78], 5 cells.  It is an age of 83.25
  years, not a code: the source `age4` (`1997/Data/Anthropometry_R1-R4.tab`)
  is in years and the library multiplies it by 12; the file measures every
  age (4,771 of 9,397 `age4` values are 18 or more) and holds no 999; the
  five adults are about 80, 80.5 and 81 in the three earlier rounds.  The
  ruling's premise (no child can be 999 months old) does not apply.  If it
  stays served, it belongs with the computed rows below.

- **Identifiers, not amounts** (17): Malawi `plot_inputs.Source_row` [162,
  166, 168, 170-173, 177, 203, 206, 210]; Burkina Faso
  `community_prices.SourceRow` 2018-19 [218-222, 229].
- **Computed by the library, not read** (32): `nutrition` nutrients, GhanaLSS
  [112, 143, 153, 154, 161], Ethiopia [125, 130, 175, 182, 185], Uganda [158,
  160, 189]; Uganda `shocks.Onset` [46, 79, 84, 99, 100, 110, 114, 123, 129,
  131, 135]; GhanaAHIES hours [90, 91, 94, 107, 108]; `plot_labor.PersonDays`,
  a sum of worker groups, Togo 2018 [115] and Mali 2017-18 [155]; GhanaLSS
  1998-99 8H `food_acquired.Expenditure` [226].
- **Sums that read a blank as 0** (15): Uganda earnings, enterprise income and
  income [142, 145, 147, 167, 178, 180, 184, 192, 193, 200, 204, 205, 208];
  Malawi `ag_i03` `crop_production.Value_sold` [23, 198].
- **A classification code** (2): GhanaLSS `labor.Occupation` 99, 1987-88 and
  1988-89 [27, 29] (ruling, item 8).
- **Read as real, by ruling** (7): EthiopiaRHS 1999 `LivestockIncome` 999 [35]
  (item 6); elevations of 999 m, Tanzania `HouseholdElevation` 2010-11 [127]
  and Ethiopia `PlotElevation` 2013-14 and 2015-16 [194, 195] (item 5); Panama
  2008 `food_acquired.Quantity` 999 g [191] and GhanaLSS 2016-17
  `community_prices` `Price` and `NumberOfUnits` 999 [128, 187], whose peers'
  ranges contain 999 (item 10).  `missing_codes.yml` has no record for "not
  decoded", so these are recorded in each country's CONTENTS (GhanaLSS's peers
  also in a comment in its decision file; Panama has no decision file).
- Not in the queue: six values that became a column maximum once the code
  above them was decoded (Ethiopia `SB_hrs` 98 in 2013-14 and 2015-16,
  Ethiopia `assets.Quantity` 98 in 2013-14 and 2015-16, Niger 2011-12
  `as03bq05` 98 and `plot_inputs.Quantity` 998) are left to tier C by ruling
  (item 9); no tier-C entry was added, so they are neither decoded nor warned.
  Mali 2018-19 `plot_labor.PersonDays` 999 is a sum, as above.

Decoded although they read as real, by ruling: Uganda `CEB07` = 999 in
2018-19 and 2019-20 (one cell each: Eggs, quantity 3, so 333 a unit against
other purchases of 330-500) and Nigeria 2010-11 `s8q4` = 999 (item 312; other
amounts 5-12,000 naira, median 350, 20% at 999 or more).

What remains here is the ages.

## Ages 97-99

Served `household_roster` `Age` takes 97, 98 or 99 in 30 countries and 100
country-waves (`tierb_age_candidates.json`; 19 rows of the tier-B queue).  None
of the source variables is decoded: where they carry nonresponse labels they
also carry answer labels, so they are `keep`.

What the evidence is consistent with:

- **GhanaLSS 99 is a top code.** It is the maximum in all seven waves, and it
  holds 1.3 to 5.6 times the mean count at 94-96.
- **Uganda 2011-12 99 is a sentinel.** There are 116 ages of 99 against 0-3 at
  each of 94-98.  Of those 116, 67 carry birth year `h2q9c` = 9999, and six
  carry a birth year (1979-2008) that cannot give that age.
  `Uganda/_/CONTENTS.org` already says 99 in `h2q8` "needs its own evidence";
  this is that evidence.
- **Elsewhere 97-99 sit in a tail that continues past 100**, which reads as
  reported ages.

## Asset ages

Ten queue rows are `assets.Age`, years of possession, not a person's age:
99 in Burkina Faso 2014 [30], Niger 2011-12 [33] and 2014-15 [51], Guatemala
2000 [54], Nigeria 2015Q3 [68], 2012Q3 [92] and 2010Q3 [93], Serbia 2007 [104]
and Malawi 2004-05 [119]; and -1 in Burkina Faso 2021-22 [202], which GH #2058
keeps served as unresolved (`Burkina_Faso/_/CONTENTS.org`).  They stay served
because `sweep/missing-code-decisions-20261221` read "ages" in the 2026-12-21
ruling as any served `Age` column; no ruling names them separately.  A
decision is wanted on whether a 99-year possession is a code.

## Cache cost

Each decision edits a country's decision files and re-warms that country's
tables only.  Bundling decisions by country keeps the cost to one re-warm each.

## §9 Shared-repository footprint and items not done
- A ref `refs/mcd/dev` was created by mistake in the shared repository
  (`/local/job43405246/mirrors/LSMS_Library/.git`) and deleted at once
  (`git update-ref -d`); none remains.
- `git fetch https://github.com/ligon/LSMS_Library.git development` was run
  twice, read-only, into this worktree's FETCH_HEAD (`5b50bfdea`, then
  `8034b77db`); the objects land in the shared store.  `git fetch origin
  <sha>` fetched the sweep-branch tips that were missing, with no ref updated.
- Unreferenced scratch commits (`73e4e5fb7`, a merge of this branch and
  development, and one candidate tree for the CONTENTS move below) were written
  to the shared store by `git commit-tree` and are on no ref; the tested merge
  was rebuilt inside the compute step's own clone.
- After the relays, GitHub was read into a scratch bare clone outside the
  shared repository (`/local/job43405246/mcd-mt.git`, blobless: development,
  the five PR heads), the origin mirror's `sweep/*` heads were fetched into
  it, and merge-tree ran there.  Branch commits reached the compute node as
  bundles (`sue-compute/mcd{2..8}.bundle`), and GitHub development as
  `sue-compute/dev7b85.bundle` / `dev05f3.bundle`, made from the scratch
  clone (local refs `dev7b85`, `dev05f3` there); merges for measurement (with
  development, with PR #2235) were made only inside step clones on the node,
  never published.  The hash probe used `git worktree` inside its own step
  clone on the node.
- Not edited (shared files): CLAUDE.md and AGENTS.md line 634 still list tier B
  as "(Burkina Faso, Mali, Niger)"; CotedIvoire was already curated at base, and
  this branch brings the curated countries to 19 (15 new).  `docs/guide/missing-codes.md` names no
  list.  (Mali `_/derivations.yml`'s "Do not infer a 999998 mask" is now
  edited, by ruling: §6 item 12.)

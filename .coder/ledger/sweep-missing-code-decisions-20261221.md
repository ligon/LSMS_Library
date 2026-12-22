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
  column, including asset ages (see §6).

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| paired decode (#2060) | reuse `when:` twice | `decode` reads `when:` on the raw frame before masking |
| ruling evidence | reuse `kind: issue` | no new kind; see §3 |

## §6 Open questions for the human

Each item is a candidate this lane did NOT decode, or a side effect of a decode
that no ruling settles.  Census rank numbers are those of `tierb_queue.json`.

1. **Burkina Faso `pm2` = 999 (rank 12, `assets.Quantity` 2014, 40 cells).**
   #2059's ruling says "Leave `pm3`/`pm2` alone"; #2161's says decode every
   non-age candidate.  Not decoded.  Which ruling governs `pm2`?
2. **Benin and Côte d'Ivoire crop dispositions (ranks 45, 61, and 2 of rank 48's 8
   cells).**  Benin `s16dq05a` 9,999 (2 cells); CIV `s16dq02a` (1), `s16dq05a` (3),
   `s16dq13a` (6).  Decoded at first (`e5aec9175`), then withdrawn (`3b971c60f`):
   a decoded disposition drops out of the harvest-from-dispositions sum, so the
   derivation fired on the other dispositions and served new partial totals
   (CIV E2_996003 `Igname` 5 `Sac gros`, E2_439011 `Maïs` 1 `Sac moyen`).  In Benin
   139005 `Ananas` it went from no harvest to a SERVED 9,999 Kg: a second 9,999 in
   another `s16d` disposition, which the census did not queue because it was not
   served.  Decode the dispositions AND refuse the derivation when any operand is
   decoded (a script change), or leave them served?
3. **Ethiopia work dummies.**  `ethiopia.py` `_dummy` uses `Series.mask`, which
   treats an NA condition as a match, so blank hours serve the dummy False; on
   base that is already 4,187-4,591 persons per activity and wave.  The hours
   decodes add 17 (farm 2, SB 6, wage 9), each True -> False.  Should blank hours
   serve the dummy NA?  `_dummy` is not edited here.
4. **Nigeria `s8q4` = 999 (rank 211, `nonfood_expenditures` 2010Q3, 1 cell) is
   unreachable.**  `2010-11/_/nonfood_expenditures.py` reads
   `sect82_plantingw1.csv` through the countries-root path
   `Nigeria/2010-11/Data/...`, which the decode keys as
   `2010-11/_/Nigeria/2010-11/Data/sect82_plantingw1.csv`, so no decision on the
   source file reaches it (the table was frame-equal with the entry shipped;
   entry withdrawn).  Fix the script's path, or the decode's keying (a
   `missing_codes.py` edit, which re-warms the corpus)?
5. **Geovariables, raster values rather than answers.**  Ethiopia
   `plot_features.PlotElevation` 999 (ranks 194, 195); Tanzania
   `household_geovariables.HouseholdElevation` 999 (rank 127, `HH.Geovariables_Y2`
   `soil01`).  Decode?
6. **EthiopiaRHS `income.LivestockIncome` 999 (rank 35).**  The source is the file
   `EthiopiaRHS/_/CONTENTS.org` holds as WAITING (wrong-wave file); not traced
   to one variable with confidence.  Not decoded.
7. **Uganda `food_acquired.Expenditure` 999 (ranks 216, 217; `CEB07`).**
   Decoding moves the content hashes pinned in `tests/fixtures/uganda_baseline.json`
   (`food_acquired` per wave).  Regenerate the baseline fixture?
8. **GhanaLSS `labor.Occupation` 99 (ranks 27, 29; 547 + 467 cells).**  A
   classification code, not an amount; decoding deletes a category.  Not decoded.
9. **Newly exposed maxima** (census at head, not in the queue): Ethiopia
   `assets.Quantity` 98 (2013-14, 2015-16, 1 cell each), Ethiopia
   `people_last7days.SB_hrs` 98 (2013-14 10, 2015-16 8), Niger
   `cultivation_records.as03bq05` 98 (2011-12, 1), Niger `plot_inputs.Quantity`
   998 (2011-12, 1).  With 99 / 999 decoded, these are the new maxima.  Decode?
10. **Values the ruling decodes that read as real** (decoded, as ruled; confirm or
    reverse): Panama 999 g of `Pastas De Tomate` at B/.3.13; GhanaLSS 2016-17
    `g7price` prices of 999 (a washing machine among 970-1,430) and grams;
    GhanaLSS 1987-88 `EARN` 7,777; Ethiopia W1 `Weight` 97 kg (3 cells).
11. **GhanaLSS non-food partial sum** (accepted): household 70969/15 `Plastic
    street sandals`, `s9aq4` 9,999 beside `s9aq2` 17, now serves 17 (was 10,016).
12. **Records this ruling overrides** (quoted, not rewritten, in each CONTENTS):
    Niger R37 (a) "literal 999 served as recorded" for `as03eq08` (41 cells),
    the Section 2C "as served until someone reads the questionnaire", the
    `as03dq04` "literal count99 stays recorded", GH #1997's known-unit 999 on
    `ms13q03a` (2011-12 P2; P1's 999 is decoded too, 2 purchase rows in all), and the GH #1088 "unrelated values" 9,997 / 9,998; Mali
    `_/derivations.yml` "Do not infer a 999998 mask" (left as text: the decode
    happens before `mali.py`, so the assumption no longer describes the served
    value; edit the derivation text?); Malawi's asset upper-censoring,
    livestock and `-5` notes (see `Malawi/_/CONTENTS.org`).
13. **Native derivation inputs and decoded rows.**  `derivation_inputs` reads
    natively (by design), so it returns rows a decode removed from the served
    table (Mali `gram-centilitre-poids` 1 row, Niger `survey-kg-estimate` 1 row),
    and a registered deletion's inputs do not list a row the decode emptied
    (Malawi `plot_inputs` 2019-20 Module G line 4438).  The three tests now say
    so; is that the intended contract?
14. **Flags that follow a decoded quantity.**  Nigeria `plot_inputs.Purchased`
    True -> NA on 10 rows; Malawi `Received_as_gift` / `Unit_received_as_gift`
    on 1 row; CIV `Derivation` `harvest-to-date` and Niger `survey-kg-estimate`
    dropped from 6 and 1 decoded rows.  Accept?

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
  `ms13q03a` entry made unconditional).  It FAILS at the per-country #2161
  commits between `885e51715` and `49d312398` (it was updated with Tanzania,
  Guyana and GhanaSPS); only the head is meant to pass.

### Decisions shipped (head)

| | Benin | Burkina | CIV | Ethiopia | GhanaLSS | GhanaSPS | Guatemala | GNB | Guyana | Malawi | Mali | Niger | Nigeria | Panama | Senegal | S. Africa | Tajikistan | Tanzania | Togo | Uganda |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| #2161 | 3 | 5 | 4 | 12 | 8 | 2 | 1 | 1 | 2 | 20 | 5 | 19 (+1 edited) | 10 | 1 | 4 | 1 | 1 | 2 | 2 | 4 |
| #2059/60/62 | 2 | 6 | | | | | | | | | | 6 | | | | | | | | |

Overlap: queue ranks 1, 2, 3, 5 are #2060's pairs; 8 and 15 are #2059's;
137, 140, 156, 183, 196, 214 are #2062's.  Rank 6 (Guatemala `p14a05`) is #2061's
cell, decoded here under #2161.

### Census (s10.8 filter; `out/mcd-cen-base`, `out/mcd-cen-head`)
- Base `ca9424412`: 2,522 candidates, 233 kept = the 230 queue rows exactly, plus
  Burkina `plot_inputs.s16bq07a` 9,999 and Senegal `s16bq07a` (both decoded
  here by the `s16bq07a` decisions) and Mali `plot_labor.PersonDays` 2018-19 999
  (a sum; exception).
- Head: 2,397 candidates, 114 kept.  Of the 230 queue rows 123 are gone and 107
  remain: the 30 ages and 77 listed exceptions (identifiers: Malawi
  `Source_row` 11, Burkina `SourceRow` 6; computed: `nutrition` 13, Uganda
  `Onset` 11, GhanaAHIES hours 5, `PersonDays` Mali 155 and Togo 115, GhanaLSS
  8H 226; sums that read blank as 0: Uganda earnings/enterprise/income 13, Malawi
  `ag_i03` 23 and 198; classification: GhanaLSS `Occupation` 27, 29; §6 items:
  12, 35, 45, 48, 61, 127, 194, 195, 211, 216, 217).  Not in the queue: the
  Mali 2018-19 sum above and the six newly exposed maxima of §6 item 9.

### Measured, cold, base `mcd-base3` vs head arms (private roots)
Arms: `h-nonisa` (`aae636950`), `h-isa` (`e5aec9175`), `h-tg` (`203bd91c1`),
`h-gh` (`5c08fd2b1`), `h-bc` (`bdf407299`, after the withdrawal).  Later commits
change no decision of these countries.  Every other table of each country is
frame-equal; every changed column's code cells go to NA with no code -> other
value, except where noted.  "code cells" = cells holding a ruled code that are
NA at head, plus rows dropped while holding one.

| country | arm | tables equal / built | changed tables: code cells -> NA (rows dropped) | other cells moved |
|---|---|---|---|---|
| Benin | mcd-cmp-f | 19 / 22 | assets 88; plot_inputs 5; plot_labor 1 |  |
| Burkina_Faso | mcd-cmp-d | 22 / 24 | assets 1067; plot_inputs 12 |  |
| CotedIvoire | mcd-cmp-f | 20 / 21 | crop_production 28 | crop_production: Derivation 6 |
| Ethiopia | mcd-cmp-d | 21 / 24 | anthropometry 4; assets 16 (16); people_last7days 17 | people_last7days: SOB_work 6, farm_work 2, wage_work 9 |
| GhanaLSS | mcd-cmp-e | 17 / 21 | community_prices 5 (7) code->other 4; labor 1; nonfood_expenditures 8 (8); plot_features 1 | community_prices: Price 3; nonfood_expenditures: Expenditure 1 |
| GhanaSPS | mcd-cmp-e | 11 / 13 | food_acquired 2 (1); food_quantities 0 (1) |  |
| Guatemala | mcd-cmp-e | 10 / 11 | assets 138 |  |
| Guinea-Bissau | mcd-cmp-d | 21 / 22 | crop_production 3 |  |
| Guyana | mcd-cmp-e | 7 / 8 | assets 2 |  |
| Malawi | mcd-cmp-d | 17 / 25 | assets 51; crop_production 5; food_acquired 13 (8); food_expenditures 12 (12); food_prices 2 (5); food_quantities 0 (1); livestock 5; plot_inputs 4 (2) | food_prices: Price 281; food_quantities: Quantity 288; plot_inputs: Received_as_gift 1, Unit_received_as_gift 1 |
| Mali | mcd-cmp-d | 21 / 23 | community_prices 4 (4); crop_production 13 |  |
| Niger | mcd-cmp-d | 15 / 24 | assets 123; community_prices 32; crop_production 42; cultivation_records 4; farm_cost_operands 1; food_acquired 2; food_prices 0 (1); food_quantities 0 (1); plot_inputs 64 (7) | crop_production: Derivation 1; food_prices: Price 1; food_quantities: Quantity 1 |
| Nigeria | mcd-cmp-d | 18 / 24 | anthropometry 1; assets 1; food_acquired 10 (4); food_prices 0 (6); food_quantities 0 (10); plot_inputs 34 | food_prices: Price 1271; food_quantities: Quantity 1296; plot_inputs: Purchased 10 |
| Panama | mcd-cmp-e | 2 / 5 | food_acquired 1; food_prices 0 (1); food_quantities 0 (1) | food_acquired: Price 1 |
| Senegal | mcd-cmp-d | 20 / 22 | crop_production 9; plot_inputs 25 |  |
| South Africa | mcd-cmp-e | 8 / 9 | assets 9 (9) |  |
| Tajikistan | mcd-cmp-e | 9 / 10 | housing 3 |  |
| Tanzania | mcd-cmp-d | 22 / 26 | anthropometry 1; food_acquired 1; food_expenditures 1 (1); food_prices 0 (1) |  |
| Togo | mcd-cmp-e | 20 / 22 | assets 1; nonfood_expenditures 1 |  |
| Uganda | mcd-cmp-d | 25 / 27 | nonfood_expenditures 1 (1); plot_labor 9 (1) |  |

Notes on the "other cells moved" column, each traced:
- Derived kilograms: Malawi `food_prices` / `food_quantities` (281 / 288 rows)
  and Nigeria (1,271 / 1,296), Niger `Tourteaux d'arachide` 1.587 -> 0.588 kg:
  the decoded food rows were evidence for the price-ratio kg inference.
  Panama `food_acquired.Price` follows its decoded `Quantity`.
- GhanaLSS `community_prices`: `obs` renumbers the readings that remain in a
  group; per `(t, v, j, u)` the only change is seven 999 prices removed
  (`grp_check.py`), so the "code -> other" 4 is the renumbering.
- GhanaLSS non-food: the one partial sum of §6 item 11.
- Ethiopia dummies, Nigeria `Purchased`, Malawi gift flags, CIV and Niger
  `Derivation`: §6 items 3 and 14.
- Totals: e.g. Niger `assets.Value` 49.43e9 -> 25.23e9; Burkina `assets.Value`
  34.23e9 -> 31.17e9; Guatemala `assets.Value` 192.7e6 -> 54.7e6; Malawi
  2016-17 harvest 1,871,058 -> 870,060; Malawi `livestock.HeadCount` 641,729 ->
  540,731.  Positive diffs are the negative codes (Malawi `-5`: +5).
- Reconciliation (`reconcile.py`): for every decoded (country, table, column,
  code) the census cells equal the head's code -> NA plus dropped rows holding
  the code, except the listed exceptions and derived tables.

### Hash probe (`out/mcd-hp1`; `scripts-ugr/hashprobe.py`)
Base `ca9424412` vs `a275bf176` (later commits touch only CONTENTS and tests):
`table` 394 of 559, `wave` 1,770 of 2,345, all and only the 20 edited countries
(every table and wave of each); `build_transforms_fingerprint` 0 of 45;
`framework_imports_fingerprint` 0 of 38.  Positive control (a comment appended
to Albania's tier-A file): Albania 11 tables, 66 waves, nothing else.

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

### Merge-tree (`git merge-tree --write-tree <other> HEAD`, run at `90cc5989f` and again at the branch's last commit, which only adds this line's ledger edit)
- GitHub development `8034b77db` (fetched to FETCH_HEAD, 2026-12-21): clean;
  so was `5b50bfdea` earlier, once the CONTENTS sections were moved off the end
  of the file (`0fcb17e40`; before that, Tanzania and Uganda conflicted with
  labor-gate's merged appends).  Development's only edit to a file of this
  branch's decisions is a comment and an evidence locator in
  `CotedIvoire/_/missing_codes.yml` (#1235), which merges cleanly.
- At the final run (45 `sweep/*` branches on the mirror), `crop-disposition`
  and `crop-kg` had appended to the end of `Mali` / `Nigeria` CONTENTS since
  the earlier run and conflicted with this branch's sections there; the two
  sections now sit before a later heading (as the other eleven do), and both
  branches merge cleanly.
- Every `sweep/*` branch on the mirror: clean, except
  `sweep/followups-20261219` and `sweep/review-followups-20261219`, which
  conflict with development itself in the same files (AGENTS.md, two metrology
  docs, `Uganda/_/CONTENTS.org`, `tests/test_metrology_reader.py`).  They
  conflict with this branch's base `ca9424412` in the same five files, and the
  one conflict hunk in `Uganda/_/CONTENTS.org` is byte-identical whether the
  other side is the base or this head, so this branch adds no conflict there.

## §8 Drafts (not posted)

### PR body

Title: Missing-value decisions: #2059, #2060, #2062 and the non-age rows of #2161

Resolves #2059.
Resolves #2060.
Resolves #2062.
Addresses #2161 (the non-age rows; ages 97-99 stay open by ruling).

Implements the four maintainer rulings of 2026-12-21 as tier-B decisions in
`countries/{C}/_/missing_codes.yml`, decoded at the read by the existing
machinery.  No library code changes.  The shipped curated decisions go from 30
to 151, in 20 countries:
- #2059: Burkina Faso EMC 2014 `pm4` / `pm5` = 9,999,999.
- #2060: Niger ECVMA purchase/resale all-nine amounts, only in pairs (two
  symmetric `when:` decisions per wave).
- #2062: `s12q08` / `s12q09` = 9,999 in Benin 2021-22, Burkina Faso 2021-22 (both
  catalog entries) and Niger 2018-19.
- #2161: every non-age row of the #1983 queue that traces to one source
  variable (107 new decisions and one widened).  77 non-age rows are not
  decoded: identifiers, computed values, sums that read a blank as 0, a
  classification code, and 11 rows waiting for a decision (ledger
  `sweep-missing-code-decisions-20261221` §6).
- Guatemala `p14a05` = 999,999 (queue rank 6, `assets.Value` 2000, 138 cells),
  the cell of #2061, is decoded here under #2161's ruling.  #2061 is not
  closed by this PR; the maintainer may close it against this one.

Measured cold, base against head, in private roots:
- Every table that reads a decoded variable: the ruled code cells go to NA,
  and no code becomes another value.  Every other table of the 20 countries is
  frame-equal.  Downstream movements are each traced in ledger §7 (derived
  kilograms in Malawi, Nigeria and Niger; GhanaLSS `obs` renumbering; one
  GhanaLSS non-food partial sum).
- The census at head keeps 114 rows: the 30 age rows and the 77 listed
  exceptions of the queue, six values that became a column maximum once the
  code above them was decoded (ledger §6 item 9), and Mali 2018-19
  `plot_labor.PersonDays` 999, a sum of worker groups that was kept at base too
  but was outside the queue.
- Hashes: all and only the 20 countries move (394 of 559 tables, 1,770 of
  2,345 waves); 0 of 45 build-transform and 0 of 38 framework fingerprints.
  Positive control: Albania only.
- Tests: a manifest, ruling, no-age, synthetic-decode and held-count test for
  #2161; one mutant per country and per issue, all killed.  Records the decodes
  move are re-pinned with their old values in comments.

Cache cost: a cold re-warm of the 20 countries' tables; nothing else.

Overridden records (quoted, not rewritten, in each CONTENTS): Niger R37 (a)
`as03eq08`, Section 2C, `as03dq04`, GH #1997 `ms13q03a`, GH #1088; Mali
`derivations.yml` 999998; Malawi asset, livestock and `-5` notes.

The gitnexus MCP server did not connect; call sites were swept with `rg`, and
GitHub was read with `gh`.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

### Close comment, #2059

Done on `sweep/missing-code-decisions-20261221` (commit `9151fe966`), per the
2026-12-21 ruling: `pm4` and `pm5` of the EMC 2014 asset file decode exactly
9,999,999 (tier B; evidence: the ruling, the field maximum and the mass share).
Measured cold at the branch head: Burkina 2014 `assets.Value` 306 cells and
`Purchase Price` 186 cells go to NA; every other cell that moves in the table
is another ruling's code, and no code becomes another value.  `pm3`
and `pm2` are untouched.  Separately, #2161's ruling decodes the shorter
code-shaped values the census found in `pm4` / `pm5` (999,999, 9,999, 999); `pm2`
= 999 (40 cells) is left open there, because this ruling says to leave `pm2`
alone.  Tests: `tests/test_gh2059_burkina_emc_asset_amounts.py`.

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

Title: Decide ages 97-99 in household_roster

Follow-up to #1983 and PR #2155.  The non-age rows of the tier-B queue were
decided on 2026-12-21 and are implemented on
`sweep/missing-code-decisions-20261221`: 123 of the 230 queue rows decoded; 77
non-age rows not decoded and listed there with reasons (identifiers, computed
values, sums that read a blank as 0, a classification code, and 11 rows left
for separate decisions).  What remains here is the ages.

## Ages 97-99

Served `household_roster` `Age` takes 97, 98 or 99 in 30 countries and 100
country-waves (`tierb_age_candidates.json`; 30 rows of the tier-B queue).  None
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
- Not edited (shared files): CLAUDE.md and AGENTS.md line 634 still list tier B
  as "(Burkina Faso, Mali, Niger)"; CotedIvoire was already curated at base, and
  this branch adds 17 more countries.  `docs/guide/missing-codes.md` names no
  list.  Mali `_/derivations.yml`'s "Do not infer a 999998 mask" (§6 item 12).

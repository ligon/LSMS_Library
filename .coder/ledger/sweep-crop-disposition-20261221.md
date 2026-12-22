# Prior-Art Ledger — sweep-crop-disposition-20261221 (GH #2015, #2125; #2108 next)

> Per-task ledger. Inherits `STANDING.md`; cites `CLAUDE.md`,
> `lsms_library/data_info.yml` and the design ledger
> `.coder/ledger/crop-disposition-note-20261221.md` rather than re-copying them.
> Edit in place; git history is the journal.

**Search tier used:** ripgrep + git (floor). The gitnexus MCP server failed to
connect this session (CONNECTION_CLOSED); no index was consulted. Blast radius was
swept with `rg` over `lsms_library/` and the three countries' `_/` trees.

## §1 Task, restated
Build the cross-country table `crop_disposition` designed in
`SkunkWorks/crop_disposition.org`, under the maintainer's rulings of 2026-12-21:
one long table, one row per source record and per use the instrument asks of it,
`u` and `condition` as COLUMNS, a `Response` column (reported / gate-no / gate-yes-blank
/ coded / blank / contradicts-gate), "No" served as `Quantity` 0, sold rows included
with an identity test against `crop_production`'s sales. First PR: EHCVM-2 (Mali and
Burkina Faso 2021-22 `s16d`, #2015) and Ethiopia section 11 (#2125). Uganda (#2108)
is the second PR; EHCVM 2018-19 is the third (ruled in scope 2026-12-21, Q5).

Later rulings, 2026-12-21 (relayed by the coordinator mid-lane):
- Q2 (UNPS use unit): the harvest record's Q6 unit and condition, `u_source =
  'harvest-record'`. Uganda PR; nothing here.
- Q4 (#2202): WITHHOLD the 3 Burkina derived totals in `crop_production` (a fix in
  `sweep/agw-ehcvm-malawi-20261221`). Here the stock stays `gate-yes-blank`, Quantity
  NA, never 0; I2 and I5 skip a total whose Quantity is NA, so they hold on both
  sides of that merge (`5b90012f0`'s I5 allows 3 or 0).
- Q8: one `given` token (`given_or_paid` dropped from the vocabulary).
- Q6, Q7: Uganda questions, open.

## §2 Existing machinery (this task's area)
The design ledger's §2 table stands (`crop-disposition-note-20261221.md`). Added or
leaned on here:

| symbol | path | what it does | reuse / extend / new |
|--------|------|--------------|----------------------|
| `mali.ehcvm_household_ids`, `ehcvm_crop_labels`, `ehcvm_unit_labels`, `ehcvm_crop_sold_conditions`, `ehcvm_crop_condition_labels` | `countries/Mali/_/mali.py` | crop_production's s16d decoders (id, crop, unit, state) | reuse by reference, bound from the wave `mapping.py`'s existing `get_formatting_functions` namespace |
| Burkina `_raw_crop_frames`, `_served_units`, `_s16d_quantity`, `_s16d_coded`, `CROP_CODES_FROM_TEXT` | `countries/Burkina_Faso/2021-22/_/mapping.py` | crop_production's s16d records (repeats and 1,164 placeholders out), units, 9999 mask, code-from-text labels | reuse by reference |
| Burkina script-local `_fold_table` / `_conditions` | `countries/Burkina_Faso/2021-22/_/crop_production.py` | the state fold, strictly | re-stated as `mapping._disposition_states` (a script is not importable); same table, same `ehcvm.crop_condition_codes` |
| YAML `df_edit` hook dispatch | `country.py` `Wave.grab_data.get_data` | a callable named after the table runs on the grabber frame inside `build_context` | reuse: no Makefile rule, so no Independent Wave Leaves pin moves |
| nested `file:` keys | `local_tools._collect_file_paths_from_block` | every `file:` in a block is hashed (Mali `unit_weights:` precedent) | reuse: Burkina's `crop_lines: file: Panel/s16c...` |
| `ehcvm.py` | `lsms_library/ehcvm.py` | shared EHCVM code | NOT edited: eight countries import it |
| `_eth_crop_label_map_for_wave`, `_clean_unit_label` | `countries/Ethiopia/_/ethiopia.py` | crop_production's crop table (wave-keyed overrides, GH #1252) and unit cleaner | reuse by reference (`get_formatting_functions`), ethiopia.py NOT edited (PR #2228 had just landed there) |
| `_farm_level_rows` production_obs | `ethiopia.py` | `reported:s11:<holder>:<code>` for a Farm-level section 11 sale | reuse the coordinate, plus `:<line>` where (household, holder, code) repeats |
| `_leaf.load_callable` | `lsms_library/_formatting_leaf.py` | bind one callable of a country `_/` module as a hook (the Ethiopia `shocks` precedent) | reuse |

## §3 Definitions & conventions in force
- `plot_id` `Farm-level` (structural), `production_obs` `unresolved_observation`,
  `season` `unknown_season`: `data_info.yml` Index Info `missing_level_sentinels`.
- `condition` vocabulary: `data_info.yml` Columns crop_production `condition`
  (`&crop_condition_vocabulary`, aliased by `crop_disposition.condition`).
- `u` is an open vocabulary: `data_info.yml` top, `u:` note.
- Derived values and their keys: `CLAUDE.md` "Derived Values".
- A failure must not read as absence: `CLAUDE.md` (hence `CropDispositionError(Exception)`).
- Missing-value codes: `CLAUDE.md` "Missing-value codes"; Mali and Burkina `s16d` state
  fields are tier A `role: keep`, nothing decoded; Burkina's 9999 is masked by its own
  `S16D_CODES` (ruling 2026-12-01, GH #1722).

## §4 Invariants & assumptions
- EHCVM-2 `s16d` is one record per (household, crop), no plot.
- The `sold` rows ARE crop_production's sales: I3 (design note §4).
- No `coded`, `gate-yes-blank` or `blank` row has a non-NA `Quantity` (I4).
- Every callable bound in a wave `mapping.py` is a formatter by name: the hooks import
  modules (`import lsms_library.crop_disposition as _crop_disposition`), never functions.
- mali.py resolves its categorical tables relative to the working directory, so the Mali
  hook runs its decoders inside `contextlib.chdir(<wave>/_)`, as the script does.
- A YAML hook sees `t` as an INDEX level (`check_adding_t`), not a column.
- `Derivation` is never declared in a country `data_scheme.yml`
  (`tests/test_derivations.py::test_nothing_in_a_data_scheme_names_a_derivation`).
- Ethiopia section 11 is one line per (household, holder, crop); a line can repeat that
  key (W2 150, W3 2, W4 12, W5 666 rows), never as an exact repeat. Section 11
  excludes tree/fruit/root crops in W1-W3 (section 12, not read).

## §5 Reuse decision
| quantity | decision | reason |
|----------|----------|--------|
| the long frame, `Response`, gate logic | new, `lsms_library/crop_disposition.py` | no existing builder serves uses as rows; a new module keeps the fingerprint to the participating countries |
| ids, crop labels, units, 9999 mask, record filter | reuse (country decoders) | the two tables must decode a record alike, or I3 fails |
| Burkina state fold | restated (two lines) | the original lives in a script |
| Burkina crop label of codes 55/58/64 | reuse `derive_crop_code_label`; new key `Burkina_Faso::crop_disposition::crop-code-from-roster-text` | a derived value carries its table's key |

## §6 Open questions for the human
None blocks this PR; each is built one way and named here so it can be ruled.

1. **A sale's kilograms: as recorded, or crop_production's rules?**
   `crop_disposition.Quantity_kg` (EHCVM-2 `s16dq05c`) is served as recorded, Burkina's
   9999 masked. `crop_production.Quantity_sold_kg` serves a 0 beside a sale as NA (Mali
   `ehcvm_sold_kilograms`, Burkina `derive_sold_kg_estimate`) and fills a plate sale's
   kilograms from the 2014 EMC (Burkina `emc-plate-kg`). The two differ on 4 Mali and
   13 Burkina sales. (a) keep as recorded (built); (b) apply crop_production's rules,
   with its keys. Recommend (a): this table serves answers, crop_production is the
   derived view; I3 names every difference by its crop_production key. Cost of (b):
   17 cells and two registry entries.
2. **Ethiopia's shares (#2125's "intended sales").** W1-W3 Q22 (share of the
   production for each use, "used (or will use)") and W4/W5 Q27 (share of the CURRENT
   STOCK the household will use for each) are not served. They are not amounts of a
   use of the harvest and they have two different denominators. (a) leave out (built);
   (b) serve as rows with `Percent`, a `basis` column (`production` / `stock`) and the
   use token; (c) a sibling table. Recommend (b) in a follow-up PR, once the vocabulary
   for `basis` is ruled. #2125 is therefore "Addresses", not "Resolves".
3. **Kilos plus grams, and the Birr decimal.** W1 (every use) and W2 (sale, stock) record
   kilos and grams; crop_production's sale reads the kilo part only, and W1's sale value
   reads `ph_s11q04_a` without the "BIRR Decimal" `_b`. Built: `Quantity` = kilos,
   `Quantity_g` = grams, `Value` = Birr, as crop_production, so I3 is exact. The gram
   part is positive on 230 W1 and 182 W2 sale lines, 707 and 297 stocks (2,401 W1 rows
   over all uses; step `cdb-gram`). Ethiopia CONTENTS.org ("W1/W2 harvest and sale
   component authority", 2026-11-09, and "Held W2-W5 sale export cards", 2026-11-26)
   records the decimal's scale and the blank-component rule as UNRESOLVED (GH #1570):
   "neither a decimal denominator, blank-as-zero nor a data-rounding rule is selected".
   (a) keep (built); (b) combine, once GH #1570 rules the scale and the blank rule, in
   both tables at once. Recommend (a) now, (b) with GH #1570.
4. **Planned uses in W2/W3.** Their consumption, gift, repayment, feed, seed and loss
   questions ask what "was (or will be)" used; W1 and W4/W5 ask what was. Built: served
   alike, said in CONTENTS and the module. (a) keep; (b) add a column saying what the
   question covers (#2125 asks for the "source period"). Recommend (b) with question 2.
5. **A unit recorded behind a gate No** is dropped from `u` (the instrument skipped
   it), counted in `attrs['stray_units_behind_gate_no']`. (a) keep (built); (b) serve it
   in `u_native`. Recommend (a).
6. **Which uses a wave asks** is said in data_scheme.yml / CONTENTS.org, not in the
   frame: a use not asked has no row. (a) keep; (b) an `attrs` record per wave carried
   through `Feature()` (`feature._ATTRS_CARRIERS`). Recommend (b) later; it is read-path
   only.
7. **Site Q** does not screen `crop_disposition.Quantity`. Recommend adding it to
   `quantity_audit._SCREENED_COLUMNS` on a `(t, use, u, j)` ladder in a follow-up
   (read path, 0 hashes).
8. **`Value` is monetary**, so `Feature()` adds a `currency` index level (as for every
   monetary table). Stated, not a question, unless the maintainer wants the sale value
   off this table.
9. **Ethiopia section 12 and the permanent-crop window.** W1-W3 tree/fruit/root crops
   have their own module (section 12), not read; W4/W5 permanent crops answer section 11
   over a 12-month window (GH #1256), which crop_production stamps and this table does
   not. Recommend a follow-up with question 2.
10. **Six Ethiopia sales crop_production does not serve.** A section 11 sale with a
   quantity, no positive value, and a unit other than that of the holder-crop's one
   section 9 line (W2 1, W4 4, W5 1). Each has its section 9 row; only the sale cells
   are empty there, by the rule Ethiopia CONTENTS.org states ("=Quantity_sold= on a §9
   row stays as it is: only where the sale's unit equals =u= ... Filling those rows
   would be a separate change", GH #1457). This table serves them. (a) leave
   crop_production as is (built; I3 pins the 6); (b) that separate change: serve
   `Quantity_sold` with its own `Unit_sold` on the section 9 row (the same change fills
   the 2,163 positive quantities I3 counts). Recommend (b), in the crop_production
   owner's lane. Cost: an Ethiopia re-warm.
11. **Ethiopia W4/W5 tokens.** W4/W5 Q19 asks in-kind payment "for land, labour, or ...
   for inputs": W1-W3 split those between `given` (Q10, with gifts) and
   `input_repayment` (Q11). W4/W5 Q20 asks "other purposes (such as animal feeds, seed,
   as gift, etc.)", which holds W1-W3's `animal_feed`, `seed` and the gift half of
   `given`. Built: Q19 `paid_in_kind`, Q20 `other`, so `given`, `input_repayment`,
   `animal_feed` and `seed` have no W4/W5 rows, and a cross-wave sum of `given` is not
   comparable. (a) keep (built; the vocabulary does not pretend to a split the form does
   not make); (b) serve Q19 as `given` (the ruled one token includes in-kind payments)
   and Q20 as `other`; (c) a `use_group` column mapping each wave's questions to a
   coarser comparable set (gifts and payments / feed and seed / other). Recommend (a)
   plus (c) later. Cost of (b): relabels 16,836 W4/W5 rows (9,302 + 7,534); no re-warm beyond Ethiopia.
12. **Smaller choices, built one way:**
   - A line that answers no use is dropped (W1 721 lines, W4 5), as `assemble` keeps
     records answering any use. Alternative: serve them all `blank`.
   - A line with no crop code is `j = 'unknown_crop'` (144 rows; crop_production drops
     them). Alternative: drop, as crop_production does.
   - A sold `gate-no` row serves `Quantity` 0 (the ruling) and `Value` NA (as
     recorded); crop_production serves `Value_sold` 0 for a "No". Alternative: `Value`
     0 too. Recommend asking with Q1.
   - Burkina 2021-22's cross-section `s16d` (`Data/Cross_Section/`, 13,171 records per
     Burkina CONTENTS.org) is not read, as crop_production does not read it: its 9999s
     await the R34 ruling ("(c) crop_production: STOPPED, panel only"). Follows that
     ruling.

---
### Measurements

All cold, each step in its own private data root on n0168.savio4 (job 43569066),
`--export=NONE`. Lane scripts: `/global/scratch/users/ligon/tmp/sue-compute/scripts-cdb/`.

**EHCVM-2 (#2015), Country API, at `b1e6f2171` (step `cdb-fr2-head`, measure_ehcvm2.py):**

| | Mali 2021-22 | Burkina Faso 2021-22 |
|---|---|---|
| records (household x crop) | 5,068 | 6,603 (1,164 crop-less placeholders out) |
| rows | 20,272 | 26,412 |
| consumed | reported 5,068 (4,071 > 0, 997 zero) | reported 6,586, coded 17 |
| given | reported 5,068 (1,975 > 0, 3,093 zero) | reported 6,601, coded 2 |
| sold | reported 1,140, gate-no 3,928 | reported 1,545, gate-no 5,055, coded 3 |
| stored | reported 3,271, gate-no 1,797 | reported 5,129, gate-no 1,466, gate-yes-blank 8 |
| I3 sold identity (one-to-one on (i, crop)) | 1,140 matched; Quantity, Unit, Value equal; 4 kg differ (crop_production's 0 -> NA) | 1,548 matched (incl. 3 coded quantities with values); 13 kg differ (0 -> NA, `emc-plate-kg`) |
| I2 derived totals = one-unit sums | 3,360 | 3,955 |
| I4 unknown never a number | 0 | 0 |
| #2015 filter (household-crops / >1 unit / one unit) | 4,528 / 1,168 / 3,360 | 6,209 / 2,257 / 3,952 |

**Every other Mali and Burkina table frame-equal to base** (`frames_dump.py` at
`8034b77db` vs `b1e6f2171`, `frames_cmp.py`, step `cdb-cmp1`): 47 of 47 existing
tables `assert_frame_equal` (Mali 23, Burkina 24, every table of their schemes, derived
ones included); the 2 others are the new `crop_disposition` tables.

**Hash footprint** (`scripts-ugr/hashprobe.py`, base development `8034b77db`):
- #2015 commits alone (`bc900bf52`): tables 51 of 561 = Mali 24/24 existing + new,
  Burkina 25/25 existing + new; waves 56 of 2,352 = Mali 24 of 96 and Burkina 25 of 75
  (every table's 2021-22 wave key) + 7 new keys; btf 1 (the new `crop_disposition` key);
  fwimp 0 of 38. No other country.
- With Ethiopia (`7abf22ba8`): tables 77 of 562 = Mali 25, Burkina 26, Ethiopia 26 (all 25
  existing + new); waves 186 of 2,357 = Mali 28, Burkina 28, Ethiopia 130 (all 125
  existing + 5 new); btf 1 of 46 (new key); fwimp 1 of 38 (Ethiopia: its new module imports
  `lsms_library.crop_disposition`). EthiopiaRHS and every other country unmoved.
- Positive control (a no-op statement inside `crop_disposition.assemble`): tables 77
  (Mali 25, Burkina 26, Ethiopia 26), waves 181, fwimp Ethiopia 1, btf 0 -- the shared
  module is in exactly the three countries' fingerprints. A module-level no-op moved
  nothing (`_build_registry._norm`).

**Mutants** (`mutants.sh`, step `cdb-mut3` at `5b90012f0`): baselines pass (config 34,
full 48). All 10 killed:

| mutant | tier | result |
|---|---|---|
| drop-use | config | 1 failed |
| gate-no-as-na | config | 3 failed |
| unit-in-index | config | 4 failed |
| coded-as-zero | config | 4 failed |
| no-record-filter | config | 1 failed |
| gate-no-as-blank | config | 4 failed |
| gate-ignored | config | 7 failed |
| bf-9999-not-coded | data | 1 failed |
| mali-stored-dropped | data | 1 failed |
| sold-value-wrong-var | data | 1 failed |

**Tests** (step `cdb-test1` at `b1e6f2171`, `-n 3 --dist=loadfile`): 592 passed, 3 failed
-- the two use x Response count tests (StringDtype NA vs nan in `assert_series_equal`;
fixed in `5b90012f0`, which compares plain dicts) and
`test_derivations.py::test_nothing_in_a_data_scheme_names_a_derivation` (a
`Derivation:` column under the country scheme; removed in `97cc51abe`). Rerun at the head
`d4e3319ca` (step `cdb-test2`, targeted data tier; step `cdb-cfg2`, the whole config
tier): see "Final runs" below.

**Ethiopia section 11 (#2125), Country API, at `e5b16f7b2` (step `cdb-eth3`,
`measure_eth.py`; I3 from the `cdb-efr-head` pickles, `i3_eth.py`, step `cdb-i3e2`):**
- 310,184 rows; records 8,505 / 9,474 / 8,167 / 9,302 / 7,534 (W1 drops 721 lines that
  answer no use, W4 5). Counts by wave, use and Response: CONTENTS.org entry and
  `ETHIOPIA_EXPECTED` in the tests. Sold gate-no = the CONTENTS "No, both blank"
  column line for line (6,709 / 6,978 / 6,181 / 6,724 / 4,768).
- I4: 0 numbers on an unknown; gate-no is 0 with no unit, 0 strays served.
- I3 at (t, i, holder, crop): 11,408 keys, Birr equal on all (37,165,521.45 both sides),
  0 crop_production section 11 sales missing here, 6 sales here not in crop_production
  (§6 question 10). Quantity equal on 9,277 of 9,278 (key, unit) cells crop_production
  serves; the 1 is a folded `Leafy Greens` label. 2,163 positive quantities here have no
  crop_production quantity (its unit rule; 942 / 381 / 363 / 477, W2-W5).
- `Feature('crop_disposition')` over the three countries: 356,868 rows (Ethiopia
  310,184, Burkina 26,412, Mali 20,272), index (country, t, v, i, plot_id, j, season,
  production_obs, use, currency), no NA index level, plot_id 'Farm-level' on every row.
- Every existing Ethiopia table frame-equal to base: 24 of 24 (`cdb-efr-base` at
  `8034b77db` vs `cdb-efr-head` at `e5b16f7b2`, step `cdb-ecmp`).
- Hash: re-probed at `d4e3319ca` (step `cdb-hash-f`), identical to `7abf22ba8`'s figures
  above (tables 77, waves 186, btf 1, fwimp 1; control 77 / 181 / 0 / 1).

**Ethiopia mutants** (`mutants_eth.sh`, step `cdb-emut` at `d4e3319ca`): baseline 12
passed; all 7 killed. Config: `eth-given-is-q11`, `eth-stock-ungated`,
`eth-w1-asks-consumed` (1 failed each). Data (`LSMS_NO_CACHE=1`): `eth-grams-added`,
`eth-w45-value-wrong-var`, `eth-household-not-holder` (1 failed each, in I3);
`eth-line-suffix-dropped` is stopped by the builder's own refusal of a repeated (record,
use), an error in the fixture rather than a test assertion. With the EHCVM-2 ten: 17
mutants, 16 killed by an assertion and 1 by the builder's refusal.

**Intermediate commits.** `0e0c1834f` and `7abf22ba8` raise on an Ethiopia build (`t`
read as a column; a W3 repeated line); fixed in `7abf22ba8` and `e5b16f7b2`. Not a
bisect target for Ethiopia `crop_disposition`.

**Final runs:**
- `cdb-test2` at `d4e3319ca` (`-n 4 --dist=loadfile`): `test_crop_disposition.py` (both
  tiers), `test_schema_consistency`, `test_derivations`, `test_feature_canonical_index`,
  `test_feature_required_index`, `test_burkina_faso_2021_crop_production`,
  `test_gh1437_mali_harvest_total`, `test_no_v_join_declarative`,
  `test_ethiopia_crop_production_1253_sect11_sales`,
  `test_ethiopia_crop_production_observations`,
  `test_gh1917_ethiopia_shocks_occurrence`: **698 passed, 3 skipped, 0 failed**.
- `cdb-der` at `547c651f5`: the new Burkina key test and the registration tests, 18 passed.
- `cdb-cfg2` at `d4e3319ca`: the whole config tier (`-m "not requires_s3"`, `-n 4`):
  21,110 passed, 43 skipped, 5 xfailed, **1 failed**:
  `test_feature_vocabulary.py::test_every_declared_source_feature_is_in_the_vocabulary_or_is_a_known_local_table`,
  the >= 3-declarers ratchet, which this table now meets. Fixed in `b52bff6d1`
  (`crop_disposition` in `Feature Vocabulary`, with its reason); `cdb-voc` at
  `b52bff6d1` (after the development merge): `test_feature_vocabulary`,
  `test_coverage_matrix`, `test_crop_disposition`, `test_schema_consistency`,
  `test_derivations`, `test_partial_input_plots` config tier, 494 passed. The coverage
  matrix gains a `crop_disposition` column (other countries `undeclared`);
  `.coder/coverage/latest.csv` is not regenerated here.
- `cdb-fin` at `e4c5c41ee` (final code head): `test_crop_disposition.py` (both tiers),
  `test_gh846_tanzania_food_price_capability`, `test_nonfood_expenditures_schema`,
  `test_capability`, `test_feature_vocabulary`: **122 passed, 1 skipped, 0 failed**.

**Merge-tree at the final head** (`git merge-tree --write-tree`, head `e4c5c41ee`, which
contains GitHub development `386659e7c`; every `origin/sweep/*` branch ahead of its
merge base that touches Mali, Burkina, Ethiopia, `data_info.yml` or this lane's files):
- clean: `agw-docs`, `agw-ehcvm-malawi` (`a8401c8e3`: #2203 only; the #2202 withhold
  has not landed there, and its Burkina 2018-19 edits touch nothing this table reads),
  `agw-nigeria-niger`, `agw-participation-note`, `agw-uganda`, `ehcvm-b`,
  `ethiopia-followup`, `framework-small`, `mali-sex-2168`, `missing-code-decisions`,
  `plot-labor-keys`, `tanzania-nps-plots`.
- conflict, this branch's doing, each trivial:
  - `agw-consumption-20261221`: `data_info.yml` `Feature Vocabulary`, both branches add
    an entry after `community_prices` (`consumption`, `crop_disposition`): keep both.
  - `framework-20261220`, `framework-g123-20261220`, `framework-g13-fix-20261221`:
    Burkina CONTENTS.org, two end-of-file appends: keep both.
  - `crop-kg-20261221`: Burkina and Mali CONTENTS.org end-of-file appends (keep both);
    its AGENTS.md and Ethiopia CONTENTS.org conflicts are with development itself.
- `followups-20261219`, `review-followups-20261219` conflict with development itself,
  in files this branch does not touch.

---
### Draft PR body (unposted)

Title: crop_disposition: a cross-country table of what households did with their harvest

Resolves #2015. Addresses #2125. Addresses #2108.

Registers `crop_disposition` (rulings @ligon 2026-12-21): one row per source record
and per use the instrument asks of it; `u` and `condition` are columns; `Response`
says what the file holds (`reported`, `gate-no` served as Quantity 0,
`gate-yes-blank`, `coded`, `blank`, `contradicts-gate`); sold rows included and tested
against `crop_production`'s sales. Shared code in `lsms_library/crop_disposition.py`.

- **Mali and Burkina Faso 2021-22** (`s16d`, #2015): consumed, given, sold, stored.
  Reproduces #2015's filter (Mali 4,528 / 1,168; Burkina 6,209 / 2,257). Sold rows
  equal crop_production's sales one to one (Mali 1,140, Burkina 1,548); the kilograms
  differ on 4 / 13 where crop_production applies its own rules (§6 Q1). Burkina's 8
  stocks answered Yes with no amount are `gate-yes-blank`, Quantity NA (#2202 is
  withheld in crop_production in another lane; the tests hold on both sides).
- **Ethiopia section 11, all five waves** (#2125): every use each wave asks, by its
  questionnaire (table in Ethiopia CONTENTS). The Birr of every sale equals
  crop_production's at its (holder, crop) grain. Not served yet: the Q22/Q27 shares
  (#2125's intended sales), hence "Addresses".
- Uganda (#2108) is the next PR, EHCVM 2018-19 the one after.

Cache: Mali, Burkina Faso and Ethiopia re-warm (every table of each); no other country.
`lsms_library/crop_disposition.py` is in every table's fingerprint of all three (the
positive control), so a later edit to it (the Uganda and EHCVM 2018-19 PRs) re-warms
them again.
Every existing table of the three is frame-equal to base (71 of 71).
Tests: `tests/test_crop_disposition.py` (config tier + `requires_s3`); 17 mutants
killed (one by the builder's refusal of a repeated record). Ledger:
`.coder/ledger/sweep-crop-disposition-20261221.md` (§6: 12 questions, none blocking).

🤖 Generated with [Claude Code](https://claude.com/claude-code)

---
### Draft residuals (unposted)

1. **#2125 comment.** "Section 11's realized uses are served by `crop_disposition`
   (PR ...). Not yet: the shares (W1-W3 Q22 of production, W4/W5 Q27 of the current
   stock), the section 12 dispositions of W1-W3 tree and root crops, and a column
   for the W2/W3 'was (or will be)' wording. Proposal in the ledger §6 Q2, Q4, Q9."
2. **New issue: Ethiopia crop_production drops six quantity-only sales.** (§6 Q10, with
   the six keys: W2 12030100704038 Sorghum; W4 031301088800401013 Rue,
   070108088800802014 Enset, 070702088802709104 Sorghum, 120401088801403013 Banana;
   W5 070702088802709044 Coffee.)
3. **New issue: Site Q for crop_disposition.Quantity** (§6 Q7).
4. **#2015 comment, after merge:** the counts table above, and that the kilogram
   question (§6 Q1) is open.

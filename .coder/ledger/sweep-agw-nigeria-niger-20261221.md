# Prior-Art Ledger — sweep-agw-nigeria-niger-20261221 (#2188 = P4, #2179 = P14, #2187 = P7)

> Per-task ledger. Inherits `STANDING.md` §0, `CLAUDE.md` and
> `lsms_library/data_info.yml`. Lane brief:
> `/global/scratch/users/ligon/tmp/sue-compute/tasks/lane-agw-nigeria-niger-20261221.md`
> (common rules: `lane-country-common-20261220.md`). Triage: `out/agw-triage/TRIAGE.org`
> P4, P7 and (added by the coordinator, 2026-12-21) P14. Base: GitHub development
> `8034b77db`. Owner: Sue (AgW Nigeria-Niger owner).

**Search tier used:** ripgrep + git floor. GitNexus MCP did not connect
(CONNECTION_CLOSED); `rg`/`grep` sweeps stand in for impact and context queries.

## §1 Task, restated

Three maintainer rulings of 2026-12-21, one Nigeria re-warm and one Niger re-warm.

- **#2188 (P4).** Nigeria 2024Q1 (W5, the only post-harvest `sect4a_harvestw5`
  labour wave) `people_last7days` takes its work flags from the seven-day
  questions: `wage_work` = `s4aq4`; `farm_work` = `s4aq10` OR `s4aq11`; `SOB_work`
  = `s4aq6` OR `s4aq8`; any Yes is Yes, a No needs both answers No, anything else
  is NA. Hours unchanged. The four flags are nullable Boolean in every wave
  (the #2184 / #2031 "type at the source" rule), and the Nigeria scheme declares
  them `bool`.
- **#2179 (P14).** Nigeria `crop_production` gains an optional reported column,
  `percent_planted`: W4 `s11fq1` / W5 `s11fq3` ("Approximately what percent of
  [PLOT] is planted with [CROP]?", field crops only), joined on the key
  `intercropped` already uses, served as reported and never renormalised, on the
  2019Q1 / 2024Q1 annual lines only.
- **#2187 (P7).** Niger ECVMA (2011-12, 2014-15) `plot_features` from Section 1's
  parcel roster under Niger's EHCVM area rule, with 999999 decoded as a tier-B
  missing code, a GPS 0 on a measured parcel read as no reading, and
  `MeasuredArea` / `GPSMeasured` served. Passage 1, one row per parcel.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `people_last7days_from_s4aq` | `Nigeria/_/nigeria.py:3390` | W5 builder (s4aq) | yes (#2188 test) | extend: flags from direct questions |
| `people_last7days_from_s3q` | `Nigeria/_/nigeria.py:3292` | W1-W4 builder | yes | extend: Boolean output only |
| `_dummy01` | `Nigeria/_/nigeria.py` | 1/2 -> 1.0/0.0/NaN | yes | reuse for `wage_work` |
| `_either01` | `Nigeria/_/nigeria.py:3364` | pairwise any-Yes / both-No | new test | new |
| `_work_flags_boolean` | `Nigeria/_/nigeria.py:3383` | cast the four flags | new test | new |
| `_align_intercropped` | `Nigeria/_/crop_production.py:158` | roster partner on `(hhid, plotid, cropcode)` | yes (#1045) | reuse the key |
| `_align_percent_planted` | `Nigeria/_/crop_production.py:173` | percent on the same key; raises on a repeated key | new test | new (sibling) |
| `crop_production_for_wave` | `Nigeria/_/nigeria.py:1083` | frame-dict builder | yes | extend: carries `percent_planted` |
| `_attach_hh_crop_sales` | `Nigeria/_/nigeria.py:1708` | Farm-level rows | yes | extend: float NaN for the new column |
| `plot_features_for_wave` | `Niger/_/niger.py:265` | EHCVM area rule (GPS if measured, else estimate; clamp (0,1000]) | yes | reuse the rule |
| `plot_features_for_ecvma` | `Niger/_/niger.py:422` | ECVMA Section 1 builder | new test | new (the rule + the three ruled changes) |
| `i` | `Niger/_/niger.py:20` | household id; 2014-15 appends EXTENSION | yes (#679) | reuse |
| `_owned_wave_contract` | `country.py:7850` | Independent Wave Leaves admission | yes (#1831) | reuse: two scripts enrolled |
| `_owned_mixed_wave_absences` / `_niger_ecvma_plot_features_answer` | `country.py:7947`, `:8129` | GH #1831/#1944 absence proof | yes | untouched; now declines on the shipped config |
| `missing_codes.load_decisions` | `lsms_library/missing_codes.py:415` | tier-B decisions with evidence | yes | reuse |
| `farm_size`, `yield_kg` | `transformations.py:8559`, `:7028` | consumers of `plot_features.Area` | yes | measured, not changed |

## §3 Definitions & conventions in force

- `MeasuredArea`: GPS reading alone, no fallback; "a recorded zero stays zero",
  `data_info.yml:731`. Ruling #2187 overrides the zero for Niger ECVMA; the note
  now says so (same entry).
- `AreaUnit`: "original survey unit before conversion to hectares",
  `data_info.yml` (plot_features). Nigeria precedent 'square metres'
  (`Nigeria/_/nigeria_ph_plot_features.py:50`).
- `percent_planted`: new, `data_info.yml:2025`, beside `planting_month` (the
  sibling roster fact). Named lower snake case like the other roster facts
  (`intercropped`, `planting_month`); "percent" because the values are 1-100 as
  asked; not `Share_*` because a share implies a fraction of a whole, which the
  answers are not (plot sums of 200). No existing percent/share column in the
  canonical schema or any country scheme; `cycle_area_native`'s `_native`
  suffix was considered and rejected because the unit is defined.
- Tier B: `lsms_library/missing_codes.py` (EVIDENCE_KINDS), CLAUDE.md
  "Missing-value codes in source files".
- Work flags Boolean: #2031 ruling "type at the source"; #2184 (framework-small
  lane) declares them `bool` canonically.

## §4 Invariants & assumptions

- Nigeria PP/PH: W5's labour module is post-harvest (2024Q1) only; W1-W4 are
  post-planting (`.claude/skills/add-feature/pp-ph/SKILL.md`). The #2188 change
  touches the 2024Q1 builder; W1-W4 move in dtype only (measured).
- Nigeria intercropped key `(hhid, plotid, cropcode)` is unique in both rosters
  (W4 15,363, W5 10,606 rows, 0 repeats); `_align_percent_planted` raises if not.
- Niger 2011-12 `hid` = grappe*100+menage; 2014-15 `i` carries EXTENSION
  (GH #679); 2014-15 split-off households are EXTENSION 2.
- Niger `plot_features` country compiler pins (`country.py:8165`) its own sha;
  the compiler is untouched so the pin, and the tests that use it, hold.
- Read path: `dropna(how='all')` removes a row whose every column is NA
  (four 2014-15 parcels; one 2018-19 parcel before and after).

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| ECVMA area | extend the EHCVM rule in a sibling builder | different instrument columns/units; the rule is the ruling's |
| 999999 | tier-B decision, not a builder sentinel | the ruling says tier B; the builder raises if one arrives |
| percent planted | new aligner on the existing key | the key and the planting-file read are `_align_intercropped`'s |
| W5 flags | `_dummy01` + new `_either01` | the pair rule is new |

## §6 Open questions for the human

(Numbered for the report; 0 is a merge-order fact, 1-5 bear on served values,
6-10 are bookkeeping.)

0. **A one-line conflict with `missing-code-decisions-20261221` that this lane
   cannot remove.** `tests/test_gh1983_review_fixes.py:389` pins the corpus
   count of curated missing-code decisions; this lane adds four (30 -> 34),
   that lane 125 (-> 155 at `8012e0484`). Whichever merges second sets their
   count + 4. See §10.

1. **#2187: the six other `plot_features` attributes are NA in both ECVMA waves.**
   Site B now warns six `NullReadWarning`s on every read that includes an ECVMA
   wave, and under `LSMS_READ_STRICT=1` such a read raises `NullReadError`
   (an ECVMA-only request used to return the declared empty frame). Section 1
   does ask tenure (`as01q16` / `AS01Q14`), soil (`as01q23` / `AS01Q23`) and water
   source, on codes that differ from EHCVM's `harmonize_*` tables. Map them (a
   new ruling), or accept the warnings?
2. **#2187: one 999,998 in 2014-15 `AS01Q07`** on a parcel flagged measured whose
   estimate is 80,000 m^2. Not ruled; served as recorded, `Area` 99.9998 ha
   (Site Q does not flag it). Decode it with 999,999?
3. **#2187: dead code.** `country.py`'s Niger absence proof
   (`_owned_mixed_wave_absences`' Niger branch, `_niger_ecvma_plot_features_answer`)
   now declines on the shipped config; its tests run against a restored
   pre-#2187 copy. Remove it in a follow-up, together with the compiler
   docstring (`Niger/_/plot_features.py` still says the ECVMA waves are
   deferred; editing it moves the sha that proof pins). Not done here:
   `country.py` is outside this lane.
4. **#2188: the 377 W5 business helpers** (`s4aq8` Yes, `s4aq6` No) now have
   `SOB_work` True and `SB_hrs` 0: their own hours are `s4aq9` (all 377 answer
   it, 9,544 hours), which is not read. Serve `s4aq9` into `SB_hrs` for them?
5. **Triage evidence for P7.** TRIAGE.org cites "the 2011 enumerator manual
   p. 71" for the 999999 code. The manual (read 2026-12-21) documents Q1.8 /
   Q1.9 as m^2 areas and prints no code; the decision cites field-maximum,
   mass-point and the issue instead.
6. **`MeasuredArea` and `GPSMeasured` are NA in Niger's EHCVM waves**, although
   those waves record a GPS flag and reading (the EHCVM builder already uses
   them for `Area`). #2187 ruled the ECVMA waves only; serving them for
   2018-19 / 2021-22 is a separate change (it moves EHCVM rows).
7. **`GPSMeasured` is declared in Niger's `data_scheme.yml` only**, not in
   `lsms_library/data_info.yml` (`MeasuredArea` is canonical since #2101).
   Make it canonical if a second country serves it.
8. **#2184's Nigeria CONTENTS paragraph** (framework-small lane: "No file of
   this country changed; the build still writes floats") becomes false once
   both lanes merge; my #2188 section says the build writes Boolean and how
   the two relate. Whoever merges second should trim theirs.
9. **`.coder/coverage/latest.csv`** still grades Niger `plot_features`
   2011-12 / 2014-15 `absent` ("source not declared for wave"). It is a
   generated snapshot (`make matrix`), not a verdict; it was not regenerated
   here (a corpus-wide run). No `absent_verdicts.csv` or `blessed.csv` row
   names those cells.
10. **A test in the warm Niger/Nigeria run rewrote the shared
   `Niger/var/plot_features.parquet` under another hash** (§9f). Not this
   lane's files: the six Niger plot files rerun on the rebuilt root (86
   passed) leave it fresh, as does a `Feature()` stack. Candidates are the
   other files that build Niger `plot_features`: `test_benin_2021_wave.py`,
   `test_gh1460_crop_level.py`, `test_gh1696_fertilizer_literal_ehcvm.py`,
   `test_gh1696_niger_parcel_inputs.py`, `test_gh1696_parcel_country_carrier.py`,
   `test_gh1696_registered_s16a.py`, `test_niger_crop_survey_kg.py`,
   `test_null_index_guard.py`. A served-value-neutral test-isolation hazard,
   but it can make warm tests skip as stale.

## §7 Measurements (cold, private data roots, node n0228)

### Nigeria (base `8034b77db`, head `a928a15cc`; P7 touches no Nigeria file)

All 24 frame tables built each side (the 25th hashed name is `panel_ids`, a
dict property from committed JSON).  Nigeria's build inputs are byte-identical
from `a928a15cc` to the final head (the probe below moved 0 hashes). 22 frame-equal (attrs equal on all 24).

| table | change |
|-------|--------|
| `people_last7days` | 129,817 rows both; dtype `Float64` -> `boolean` on the four flags; 0 cells moved in 2010Q3-2018Q3; 2024Q1 `wage_work` 7,583 cells, `farm_work` 729, `SOB_work` 377, `Industry` 6,061 |
| `crop_production` | 66,090 rows both; one added column `percent_planted`; the other 15 equal |

2024Q1 households (reporter's figures reproduced exactly):

| flag | base | head | both | leave | join | rows True | rows NA |
|------|------|------|------|-------|------|-----------|---------|
| `wage_work` | 3,842 | 1,291 | 1,287 | 2,555 | 4 | 7,711 -> 1,653 | 1,520 -> 2 |
| `farm_work` | 2,194 | 2,259 | 2,194 | 0 | 65 | 4,133 -> 4,862 | 2 -> 2 |
| `SOB_work` | 2,246 | 2,293 | 2,246 | 0 | 47 | 3,303 -> 3,680 | 2 -> 2 |

`Industry` non-null 7,703 -> 1,642. Hours and `working_age` unchanged.

`percent_planted`: 14,127 (2019Q1, of 14,182 annual lines) and 10,057 (2024Q1,
all annual lines); non-null on exactly the lines `intercropped` answers; 0 on
tree or Farm-level rows; range 1-100. Served plot sums: 2019Q1 7,986 plots,
3,062 > 102 (all intercropped; 4,047 intercropped plots, median 200); 2024Q1
5,847, 1,270, 2,831 (median 100). Roster (raw) re-measure: W4 1,946
intercropped maize plots, median 200, 1,575 > 102; W5 1,380, median 100, 639
> 102 (coordinator's figures reproduced). Planting-only field lines with no
post-harvest line: 148 (85 households) W4, 43 (21) W5.

### Niger (base `8034b77db`, head `530a26f76`) -- §7b

27 requests each side: all 24 frame tables (the 25th hashed name, `panel_ids`,
is a dict property read from committed JSON, not built) plus three subsets. 25
frame-equal, including
`crop_production` (49,042) and `crop_production@2011-12,2014-15` (21,839).

| request | base | head |
|---------|------|------|
| `plot_features` (all) | 12,413 rows, 9 cols | 24,707 rows, 11 cols: 2011-12 6,664, 2014-15 5,630, 2018-19 6,684, 2021-22 5,729 |
| `plot_features@2011-12` / `@2014-15` / both, cold and warm | 0 rows (declared empty frame) | 6,664 / 5,630 / 12,294, each equal to the all-waves slice |
| `plot_features@2018-19` | 6,684 | equal |

The EHCVM rows are equal to base on base's nine columns
(`assert_frame_equal`), and `MeasuredArea` / `GPSMeasured` are NA there (not
in the EHCVM builder). attrs on `plot_features` differ only by the waves
that now have rows: `population`, `recall`, `sampling` gain 2011-12 /
2014-15 records, and `missing_codes` (base null) reports the Section 1
files read: tier B 2,039 cells (= 114 + 1,610 + 29 + 286, the four
decisions) and tier A 4,660 cells in other variables of those files.

Per wave (served):

| | 2011-12 | 2014-15 |
|-|---------|---------|
| rows | 6,664 | 5,630 |
| `Area` non-null | 6,590 | 5,526 |
| `MeasuredArea` non-null | 3,142 | 3,708 |
| `Area` from the estimate | 3,448 | 1,818 |
| GPS flag True / False / NA | 3,278 / 3,367 / 19 | 3,915 / 1,700 / 15 |
| flagged measured, no reading (GPS 0 or NA) | 136 | 207 |
| `Area` median / max (ha) | 1.0 / 98.40 | 1.17 / 99.9998 (the 999,998) |

`farm_size(plot_features)` (households, total ha, median ha): base 2018-19
3,609 / 20,455.56 / 2.4458, 2021-22 3,468 / 10,819.76 / 2.0499, both equal at
head; head adds 2011-12 2,302 / 13,920.98 / 3.9371 and 2014-15 2,140 /
13,789.70 / 3.6403.

`yield_kg(crop_production, plot_features)` (`on='parcel'`, `Yield_kg`):
base 2018-19 2,059 rows (median 39.26), 2021-22 5,546 (233.67), both equal
at head; head adds 2011-12 5,070 rows (median 108.79) and 2014-15 4,062
(252.0).

Warnings (captured per request):

- `NullReadWarning` x6 (Tenure, TenureSystem, PlotCertificate, SoilType,
  SoilFertility, Irrigated) on any request including an ECVMA wave
  (base: none, because the frame was empty). §6 item 1.
- `QuantityImplausibleWarning` (Site Q, `Area`, lower tail): 2011-12 10 of
  6,664, 2014-15 8 of 5,630; EHCVM unchanged (2018-19 11 low + 9 high,
  2021-22 1 low).
- `ClusterIdentityWarning` on the all-waves frame: it now spans the declared
  2014-15 -> 2018-19 boundary (Site C, `sampling.yml`). Base's frame
  started at 2018-19.
- `CacheRebuildWarning`: a coverage miss when an all-waves request follows
  an ECVMA-only one (manifest union rule), not a stale hash.

## §8 Hashes (stash-probe, `hashprobe.py`, whole corpus)

| step | `_table_cache_hash` | `Wave._input_hash` | btf | fwimp |
|------|---------------------|--------------------|-----|-------|
| base -> `f73b7b5fa` (#2188) | 25 / 559, Nigeria only | 250 / 2,345, Nigeria only | 0 / 45 | 0 / 38 |
| `f73b7b5fa` -> `a928a15cc` (#2179) | 25 / 559, Nigeria only | 250 / 2,345, Nigeria only | 0 / 45 | 0 / 38 |
| `a928a15cc` -> `530a26f76` (#2187) | 25 / 559, Niger only | 100 / 2,345, Niger only | 0 / 45 | 0 / 38 |
| base -> `530a26f76` | 50 / 559 (Nigeria 25, Niger 25) | 350 / 2,345 | 0 / 45 | 0 / 38 |
| positive control: base + no-op in `df_data_grabber` | 559 / 559 | 2,315 / 2,345 (30 None both sides) | 45 / 45 | 11 / 38 |

| `530a26f76` -> `d3d26f1b1` (CONTENTS, a test, the `data_info.yml` note, ledger) | 0 / 559 | 0 / 2,345 | 0 / 45 | 0 / 38 |
| base -> `d3d26f1b1` (measured again) | 50 / 559 (Nigeria 25, Niger 25) | 350 / 2,345 (Nigeria 250, Niger 100) | 0 / 45 | 0 / 38 |

Commits after `d3d26f1b1` edit this ledger and two test files
(`089ffa1c1`, `2fbf2c5fc`); neither tests/ nor the ledger is a build input.

## §9 Tests and mutants

New: `tests/test_gh2188_nigeria_w5_work_flags.py`,
`tests/test_gh2179_nigeria_percent_planted.py`,
`tests/test_gh2187_niger_ecvma_plot_features.py`. Changed:
`tests/test_gh1944_niger_ecvma_plot_features.py` (pinned: an ECVMA-only request
is the declared empty frame, proved absent; now: the shipped config declines
and the request is the ordinary slice with rows; the proof's own tests run on
a restored pre-#2187 copy), `tests/test_gh1831_niger_mixed_ecvma_guard.py`
(same restoration; plus "the shipped config proves no absence"),
`tests/test_gh1831_niger_plot_leaf_enrollment.py` (all four visits admitted).

Runs on the node (n0228, private roots, BLAS pinned, `--dist=loadfile`):

- §9b, head `299fed7bc`, empty root, 26 files (the three new ones; the
  Nigeria crop and Niger plot neighbours; `test_schema_consistency`,
  `test_missing_codes`, `test_build_transform_hash`,
  `test_feature_canonical_index`, `test_gh1831_owned_country_script`,
  `test_gh1742_no_cache_country_schema`, `test_null_index_guard`): **883
  passed, 84 skipped** (cache gates), 0 failed.
- Warm, head `299fed7bc` against the head build roots: Nigeria 6 files **116
  passed, 0 skipped**; Niger 6 files **86 passed, 0 skipped**.

- §9d, widened (advisor's request): every test file naming Niger or
  Nigeria, or `missing_codes`, `people_last7days`, `plot_features`,
  `crop_production`, `percent_planted`, `MeasuredArea`, `GPSMeasured`,
  `absent_physical_waves`, the Independent Wave Leaves registry,
  `data_info.yml`, `yield_kg` or `farm_size` (551 files), head `d3d26f1b1`,
  empty root, `-n 10`: **17,286 passed, 2,956 skipped, 9 xfailed, 4 failed**
  in 83 min. Three failures, in two files, were this lane's and are fixed:
  - `test_gh1518_nigeria_w2_release_kg.py` (2 tests): its harness runs the
    real country `crop_production.py` on invented frames, and the invented W4
    / W5 planting rosters lacked the percent questions, so the aligner raised
    `KeyError` (as designed). Fixed in `089ffa1c1` (fixture columns).
  - `test_gh1983_review_fixes.py::test_every_curated_decision_names_a_file_the_library_can_fetch`
    pins the corpus count of curated decisions (30); the four Niger
    decisions make it 34. Fixed in `2fbf2c5fc`. **This line conflicts with
    `missing-code-decisions-20261221`** (which sets 155 on the same line at
    `8012e0484`); the counts add, so whichever lane merges second sets
    their count + 4. A green-at-both-heads edit that merges cleanly does not
    exist: any edit to the asserted number touches their line.
  - `test_table_structure.py::TestCachePopulation::test_at_least_one_country_has_cached_data`
    needs a warm root; it fails on an empty root at base too (§9e).
  - (the fourth failure is the second `test_gh1518` test above: three of the
    four are this lane's.)
- §9e, after the fixes, head `2fbf2c5fc` against base `8034b77db` (empty
  roots): `test_gh1518_nigeria_w2_release_kg.py`, `test_gh1983_review_fixes.py`,
  `test_table_structure.py` (+ `test_gh1518_nigeria_w1_release_kg.py` at head):
  head 135 passed, base 116 passed; the one failure on each side is
  `TestCachePopulation::test_at_least_one_country_has_cached_data`, which
  needs a warm root.
- §9g, the ISA stack (advisor's check), combo root at head: `Feature(T)(['Niger',
  'Nigeria'])` for `people_last7days` (255,111 rows; the four flags
  `boolean` in both countries), `plot_features` (82,176; `MeasuredArea`
  `Float64`, `GPSMeasured` `boolean`, Niger only) and `crop_production`
  (115,132; `percent_planted` `Float64`, Nigeria only): all three write to
  parquet.
- §9f, warm widened: the 260 test files naming Niger or Nigeria, head
  `2fbf2c5fc`, a root whose `Nigeria/` and `Niger/` are the cold-built head
  roots, `-n 10`: **9,902 passed, 124 skipped, 9 xfailed, 0 failed** (93
  min). Two of the skips were this lane's warm `plot_features` tests
  (`test_gh2187::test_served_ecvma_parcels`,
  `test_gh1944::test_warm_ecvma_only_request_is_the_ordinary_slice`): some
  test in the run rewrote the shared warm `Niger/var/plot_features.parquet`
  under another hash (19:01; not identified, a test-isolation hazard, not a
  served-value change), so they skipped as stale. After a rebuild at head
  (24,707 rows, graded fresh) both files: **42 passed, 0 skipped**.
- A full-suite base/head pair (`-n 5` each, empty roots) was started and
  stopped at 19% (both at 1 failure) because the shared node made it a
  >3 h run; the widened selection above replaced it.

§9c mutants (`scripts-agw-ngne/mutants.py`, each an exact edit, the item's
test file, restore): **14 of 14 killed**.

| mutant | killed by |
|--------|-----------|
| 2188 any-Yes needs both | test_gh2188 |
| 2188 wage from `s4aq6` | test_gh2188 |
| 2188 flags float | test_gh2188 |
| 2179 renormalise per plot | test_gh2179 |
| 2179 tree crops served (field flag > 0) | test_gh2179 |
| 2179 repeated key allowed | test_gh2179 |
| 2179 W5 reads `s11fq1` | test_gh2179 |
| 2187 decision code changed (999998) | test_gh2187 |
| 2187 GPS 0 is a reading | test_gh2187 |
| 2187 unflagged GPS used | test_gh2187 |
| 2187 999999 not refused in the builder | test_gh2187 |
| 2187 any passage admitted | test_gh2187 |
| 2187 `absent_physical_waves` kept | test_gh2187 |
| 2187 `MeasuredArea` falls back to the estimate | test_gh2187 |

## §10 Merge-tree (read-only, against fresh `origin`)

Clean against `origin/development` (`094e4e68c`) and every `origin/sweep/*2026122*`
branch at the time of writing, including `missing-code-decisions-20261221`
(`37777112a`; it edits Niger's and Nigeria's `missing_codes.yml` and both
CONTENTS; my Niger decisions sit mid-file, theirs at the header and the end:
no overlap), `agw-ehcvm-malawi-20261221` (`a8401c8e3`; Niger 2018-19/2021-22
`crop_production`, `derivations.yml`, CONTENTS: no overlap),
`framework-small-20261221` (`b789ddbb3`; #2184) and
`tanzania-nps-plots-20261221` (`05af0febd`). The last two conflicted with
`530a26f76` (Nigeria CONTENTS insertion point; the `MeasuredArea` note's last
line) and were cleared by `e67ee7636` and `299fed7bc`.

Re-fetched at `d3d26f1b1`: clean against all 45 `origin/sweep/*` branches
except `followups-20261219` (`9667ebb97`) and `review-followups-20261219`
(`d1ee0edca`), which conflict with base `8034b77db` itself, in files this lane
never touches (AGENTS.md, metrology docs and test, Uganda CONTENTS).

Semantic check of each merge (not just textual): for every branch whose diff
shares a `.py`/`.yml` file with this lane, the merged file was extracted from
`git merge-tree` and parsed on the node (`scripts-agw-ngne/merged_check.py`):
see §10b. The Independent Wave Leaves registry pins only the wave scripts and
the Makefile (`country.py:532`); no other branch touches Niger's Makefile,
`data_scheme.yml`, any `plot_features.py`, or Nigeria's build files.
`missing-code-decisions` also pins Niger decisions by variable (`ms07q05` /
`ms07q06`, Section 3E), which the four added decisions cannot break; but see
below for the corpus total.

**Final state (fetched after `2fbf2c5fc`).** Clean against GitHub development
`d84f5ee6d` (`github/development`, the PR target; its pin is still 30) and
every `origin/sweep/*` branch except:

| branch (head) | conflict | cause |
|---------------|----------|-------|
| `missing-code-decisions-20261221` (`8012e0484`) | `tests/test_gh1983_review_fixes.py:389` | both lanes edit the corpus count of curated decisions (theirs 155, this lane 34 = 30 + 4). Resolution: their count + 4. Not removable from this side: leaving the line alone keeps this branch red (34 != 30), and any edit to the number touches their line |
| `crop-kg-20261221` (`57ce711af`) | `AGENTS.md` | conflicts with base `8034b77db` itself; this lane does not touch `AGENTS.md` |
| `followups-20261219`, `review-followups-20261219` | AGENTS.md, metrology, Uganda CONTENTS | conflict with base itself |

### §10b Merged files parsed (node, `merged_check.py`, `BAD 0`)

| merged with | file | result |
|-------------|------|--------|
| missing-code-decisions | `Niger/_/missing_codes.yml` | 47 decisions load; 0 duplicate keys; my four Section 1 decisions are the only ones on `as01q08`/`as01q09`/`AS01Q06`/`AS01Q07` |
| plot-labor-keys | `Niger/_/niger.py` | compiles |
| 10 branches (agw-consumption, agw-uganda, crop-disposition, ethiopia-followup, framework, framework-g123, framework-g13-fix, framework-small, plot-labor-keys, tanzania-nps-plots) | `lsms_library/data_info.yml` | YAML loads; `MeasuredArea` and `percent_planted` present |

## §11 Second round: the maintainer's rulings of 2026-12-21 (on `107c44110`)

Four rulings, relayed by the coordinator, each a new commit on `107c44110`
(no rebase):

| item | ruling | commit |
|------|--------|--------|
| #2188 | read `s4aq9`: serve a business helper's own hours in `SB_hrs` | `0a2c2d5c9` |
| #2187 | decode the 2014-15 GPS area of 999,998 m^2 as missing (tier B) | `32dbef641` |
| #2187 | wire `GPSMeasured` / `MeasuredArea` in the EHCVM waves | `30e7aa42a` |
| #2187 | map tenure, soil and irrigation from ECVMA Section 1, each wave's own codes | `81a9bb5ec` |
| -- | merge GitHub development `05f3ea86f` (merge commit, no conflicts) | `41d9b6e7b` |

Count pin: this lane's `tests/test_gh1983_review_fixes.py` line is now **35**
(30 + 5: the 999,998 decision is the fifth). The coordinator's 159 for the
second-merging PR becomes **160** (missing-code-decisions' 155 + 5).

(Measurements, hashes, mutants and the merged-tree tests follow below as
they complete.)

## Draft PR body (unposted)

Title: AgW Nigeria-Niger: W5 work flags, percent_planted, Niger ECVMA plot_features

```
Addresses #2188, #2179 and #2187 (maintainer rulings of 2026-12-21). Three
items, one commit each plus small follow-ups; no closing keywords.

### #2188 -- Nigeria W5 people_last7days work flags (f73b7b5fa, e67ee7636)
2024Q1's flags now come from the seven-day questions: wage_work = s4aq4;
farm_work = s4aq10 or s4aq11; SOB_work = s4aq6 or s4aq8.  Any Yes is Yes, a
No needs both answers No, anything else is NA.  Hours are unchanged.  The
four flags are nullable Boolean in every wave, and Nigeria's scheme declares
them bool (the build-side half of #2184).
Cold, base 8034b77db: 2024Q1 wage_work households 3,842 -> 1,291 (2,555
leave, 4 join), farm_work +65, SOB_work +47; Industry non-null 7,703 -> 1,642
(it is served only where wage_work is True).  W1-W4: dtype only, 0 cells.

### #2179 -- Nigeria crop_production percent_planted (a928a15cc, cb60770d6)
New optional column: W4 s11fq1 / W5 s11fq3, joined on intercropped's key,
served as reported, never renormalised, PH annual lines only.  Served on
14,127 (2019Q1) and 10,057 (2024Q1) lines, exactly where intercropped
answers; NA on tree and Farm-level rows.  Declared once in data_info.yml.
Plot sums are not 100: 3,062 of 7,986 answered 2019Q1 plots exceed 102, all
intercropped (median 200); 1,270 of 5,847 in 2024Q1.

### #2187 -- Niger ECVMA plot_features (530a26f76, 299fed7bc)
2011-12 and 2014-15 plot_features from Section 1, passage 1, one row per
parcel, plot_id {field}_{parcel}, under Niger's EHCVM area rule.  999999 is a
tier-B missing code (four decisions in Niger/_/missing_codes.yml); a GPS 0
on a parcel flagged measured is no reading; MeasuredArea (GPS alone) and
GPSMeasured are served, and AreaUnit says square metres.
Rows: 2011-12 6,664 (Area 6,590, MeasuredArea 3,142); 2014-15 5,630 (5,526,
3,708).  Was the declared empty frame.  The two ECVMA wave scripts are
enrolled in the Independent Wave Leaves registry and absent_physical_waves
is gone.  Cold, base 8034b77db: every other Niger table and request is
frame-equal; the EHCVM plot_features rows are equal on base's columns.
farm_size gains 2011-12 (2,302 households, median 3.94 ha) and 2014-15
(2,140, 3.64 ha); yield_kg gains 5,070 and 4,062 rows; EHCVM values equal.
New warnings on ECVMA requests: six NullReadWarnings (the tenure, soil and
irrigation attributes are NA), Site Q low tail 10 and 8 parcels.

### Cost
Hash stash-probe over the whole corpus: base -> head moves 50 of 559
_table_cache_hash (Nigeria 25, Niger 25) and 350 of 2,345 Wave._input_hash,
0 of 45 build_transforms_fingerprint, 0 of 38 framework_imports_fingerprint.
Positive control (no-op in df_data_grabber) moves 559 / 2,315 / 45 / 11.

### Tests
New: test_gh2188_nigeria_w5_work_flags.py, test_gh2179_nigeria_percent_planted.py,
test_gh2187_niger_ecvma_plot_features.py.  Changed: test_gh1944 (pinned that
an ECVMA-only request is the declared empty frame; now pins that the shipped
config declines that answer, with the proof's own tests on a restored
pre-#2187 copy), test_gh1831_niger_mixed_ecvma_guard, test_gh1831_niger_plot_leaf_enrollment.
Widened run (551 files naming Niger/Nigeria or the touched tables and
modules, empty root): 17,286 passed, 4 failed; three of the failures, in two
files, were this lane's (a harness fixture and the shipped-decision count),
fixed in 089ffa1c1 and 2fbf2c5fc; the fourth needs a warm root and fails at
base too.  Warm run of
the 260 Niger/Nigeria files against cold-built head roots: 9,902 passed, 0
failed.  14 mutants, 14 killed.

Known conflict: tests/test_gh1983_review_fixes.py:389 (the corpus count of
curated missing-code decisions) is edited by this PR (34) and by the
missing-code-decisions lane (155); the counts add, so the second to merge
sets their count + 4.

### Open questions (ledger section 6)
NA tenure/soil attributes on the ECVMA waves now warn (Site B) and fail under
LSMS_READ_STRICT; one 999,998 GPS area; dead Niger absence code in
country.py; the 377 W5 business helpers' hours (s4aq9).

Merge-tree clean against GitHub development (d84f5ee6d) and every sweep
branch except missing-code-decisions (the one count line above), and two
branches that conflict with base itself in files this PR does not touch
(crop-kg-20261221: AGENTS.md; the 20261219 follow-ups).

🤖 Generated with [Claude Code](https://claude.com/claude-code)
```

---
### Phase 3 -- verification

- `_either01`, `_work_flags_boolean`, `people_last7days_from_s4aq` -- OK
  (anchored on §1, §4): the rule is the ruling's; W1-W4 measured dtype-only.
- `_align_percent_planted` -- OK (§2, §5): same key and read as
  `_align_intercropped`; not a reinvention (a different question, a raise on
  a repeated key that the intercropped aligner does not need).
- `plot_features_for_ecvma` -- OK (§2, §3, §5): the EHCVM area rule of
  `plot_features_for_wave`, with the three ruled changes; not merged into it
  because the instruments' columns and units differ.
- Four tier-B decisions -- OK (§3): `load_decisions` accepts them; evidence
  kinds from `EVIDENCE_KINDS`.
- `percent_planted` / `MeasuredArea` note in `data_info.yml` -- OK (§3).
- `country.py` absence proof -- not changed; §6 item 3.

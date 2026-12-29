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

**Status 2026-12-21 (second round).** Ruled and done (§11): items 1 (map
Section 1), 2 (decode 999,998), 4 (read `s4aq9`), 6 (EHCVM `GPSMeasured` /
`MeasuredArea`), 7 (keep `GPSMeasured` Niger-only), 5 (the evidence actually
held is stated). Item 0's count is now 35 here, so the second merge sets 160.
New questions from the second round are items 11-16 at the end of this
section.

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
11. **`SoilFertility` on the ECVMA waves.** Not asked by either instrument, so
   it is NA and Site B still warns once; a strict ECVMA-only read raises
   `NullReadError` on it. `optional: true` makes it pass (measured, §11d) but is
   country-grain and would disarm Site B on the EHCVM waves, which ask it.
   A wave-grain exemption does not exist (CLAUDE.md, "Known granularity
   mismatch").
12. **999 m^2 in 2014-15 `AS01Q07`**: 39 parcels, a mass point; 38 flagged
   unmeasured (never read), one flagged measured and served as 0.0999 ha.
13. **Answered but NA**: `TenureSystem` (attestation de vente, other document,
   none: EHCVM precedent) and `Irrigated` ("autre" source, non concerné,
   manquant: 55 and 76 parcels), where EHCVM serves False for every
   non-irrigation answer.
14. **`PlotCertificate`**: ECVMA "autre document" -> True; EHCVM "Autre" -> NA.
15. **The 51 W5 members who answer Yes to both** business questions keep
   `s4aq7`; their `s4aq9` (1,003 hours) is not added.
16. **Niger 2018-19 `s16aq47` scale**: 26 flagged readings at or under 1,000 ha
   exceed 1,000 times the estimate; 22 exceed 100 ha (2021-22: 1 and 0).
   Served in `Area` since GH #167 and now in `MeasuredArea`.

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
(no rebase), then a merge of GitHub development:

| item | ruling | commit |
|------|--------|--------|
| #2188 | "read `s4aq9`": serve a business helper's own hours in `SB_hrs` | `0a2c2d5c9` |
| #2187 | decode the 2014-15 GPS area of 999,998 m^2 as missing (tier B) | `32dbef641` |
| #2187 | wire `GPSMeasured` / `MeasuredArea` in the EHCVM waves | `30e7aa42a` |
| #2187 | map tenure, soil and irrigation from ECVMA Section 1, each wave's own codes | `81a9bb5ec` |
| -- | merge GitHub development `05f3ea86f` (merge commit, no textual conflict) | `41d9b6e7b` |
| #2187 | 2014-15 served counts after the decode; EHCVM counts and caveats in CONTENTS | `23ed12bbf` |

**Where measured.** Cold measurements, the hash probe and the mutants are at
pre-merge `81a9bb5ec` against base `8034b77db`: the merge brings other lanes'
Niger changes (`niger.py` and two `plot_labor.py` wave scripts from #2239),
which would otherwise be counted as this lane's. The merged tree is tested
separately (below).

### §11a #2188: `s4aq9` (`0a2c2d5c9`)

A business helper (`s4aq6` No, `s4aq8` Yes) is served `SB_hrs = s4aq9`. A
member who answers Yes to both keeps `s4aq7`; `s4aq9` is never summed with it.
Cold, base `8034b77db` against `81a9bb5ec`, `people_last7days`: 2024Q1
`SB_hrs` changes on exactly 377 cells, all from 0, which are the raw helper set:
9,544 hours, range 1-80, median 21. Rows with `SB_hrs > 0` go 3,303 -> 3,680;
no `SOB_work` True row has `SB_hrs` 0. W1-W4: 0 cells. The 51 members (43
households) who answer Yes to both keep `s4aq7` (1,385 hours); their `s4aq9`
(1,003 hours, median 15, max 48) is not added (open question 6 below).
**Site Q** (the GH #1967 hours screen): no report on any hours column in any
wave, at base or head. 2024Q1 `SB_hrs`'s p90 stays 56 (positive rows 3,303 ->
3,680), so the threshold is 5,600 hours; the largest helper value is 80. Every other Nigeria table is frame-equal except
`crop_production` (`percent_planted`, #2179, unchanged from §7).

### §11b #2187: 999,998 (`32dbef641`)

A fifth tier-B decision in `Niger/_/missing_codes.yml`: `ECVMA2_AS1P1.dta`
`AS01Q07`, code 999998, meaning missing, with its own evidence (the 999,999
entry's mass-point evidence does not hold for one row). The evidence held:
- the ruling (the triage's "enumerator manual p. 71" does not hold: the 2011
  manual documents Q1.8 / Q1.9 in m^2 and prints no code);
- field maximum: one row (GRAPPE 176, MENAGE 3, EXTENSION 0, field 2, parcel 1;
  flagged measured; estimate 80,000 m^2), one below 999,999 (286 rows); the
  next value is 989,862, once;
- the "...98" family: 2011-12 labels 98, 9998 and 9,999,998 "ne sait pas";
  in the same file `AS01Q20` / `AS01Q21` hold 999,998 on 70 and 62 rows; 2011-12
  `as02aq05` (an m^2 area) holds 999,998 on 24 rows beside 999,999 on 40.

**Near the code**: no other parcel. Below 999,998 the GPS fields' next values
are 989,862 (2014-15) and 983,989 (2011-12), once each; neither estimate
field holds 999,998. **But** 2014-15 `AS01Q07` holds **999 m^2 on 39 parcels** (values 980
to 1,020 otherwise at most once each; 2011-12 has none): 38 flagged unmeasured,
one flagged measured and served as a 0.0999 ha reading (open question 5).
`plot_features_for_ecvma` now raises if 999998 reaches it.
Served change (cold, against `530a26f76`): exactly that parcel, `Area` 99.9998
-> 8.0 (its estimate), `MeasuredArea` 99.9998 -> NA; `farm_size` 2014-15 total
13,789.70 -> 13,697.70 ha (median 3.64 unchanged). Shipped curated decisions:
**35** (30 + 5); the coordinator's 159 becomes **160**.

### §11c #2187: EHCVM `GPSMeasured` / `MeasuredArea` (`30e7aa42a`)

Built in `niger.plot_features_for_wave` (no wave script edit, so no registry
pin moves): `GPSMeasured` = `s16aq45` (1 True, 2 False, else NA);
`MeasuredArea` = `s16aq47` on a parcel flagged measured, under `Area`'s GH #327
clamp (a 0 or a reading above 1,000 ha is NA), never the estimate. Cold:

| | 2018-19 | 2021-22 |
|-|-|-|
| `GPSMeasured` True / False / NA | 6,026 / 658 / 0 | 4,594 / 1,133 / 2 |
| `MeasuredArea` served | 6,004 | 4,590 |
| flagged; `MeasuredArea` NA, `Area` from the estimate (no reading) | 2 | 4 |
| flagged; both NA (5 zeros, 8 > 1,000 ha, 7 no reading and no estimate: checked on the raw file) | 20 | 0 |
| `MeasuredArea` median, max (ha) | 1.21, 776.29 | 1.23, 37.73 |

The EHCVM rows are `assert_frame_equal` to base on base's nine columns;
`MeasuredArea` equals `Area` wherever served and only on flagged parcels;
`yield_kg` and `farm_size` EHCVM values are equal to base. `GPSMeasured` stays
declared for Niger only. The canonical `MeasuredArea` note now says Niger's
screen rejects a 0 (a `data_info.yml` note: no hash moves, §8). Caveat (open
question 7): 26 flagged 2018-19 readings at or under 1,000 ha are more than
1,000 times the estimate, and 22 exceed 100 ha; `Area` has served them since
GH #167 and `MeasuredArea` now does too (Benin records the same two-scale
pattern).

### §11d #2187: Section 1 attributes (`81a9bb5ec`)

**Idiosyncrasy relied on** (read in `Niger/_/CONTENTS.org` first; now recorded
there): the 2011-12 French release's value labels on `as01q16` swap codes 2 and
4 (`2 prêt (gratuit)`, `4 location`). Both questionnaires (Q1.16: 1 Propriété,
2 Location, 3 Hypothèque (mise en gage), 4 Prêt (gratuit), 5 Autres), the
English release's labels (2 Rent, 4 Loan) and the data's own skip agree on the
questionnaire: Q1.22, the rent or pledge amount, is answered by all 138 code-2
and 149 code-3 parcels and by none of the 915 code 4 (median 10,500 and 30,000
FCFA). Also relied on: the land document is asked of owners only (2011-12
Propriété; 2014-15 Propriété and Copropriété); the two waves ask different
water questions; neither questionnaire asks soil quality.

Maps (`niger.py`: `ECVMA_SECTION_1`, `ECVMA_DOCUMENT_CERTIFICATE`,
`ECVMA_DOCUMENT_TENURE_SYSTEM`, `ECVMA_SOIL`, `ECVMA_IRRIGATION_SOURCES`), one
per question per wave on the wave's own codes; a code a map does not list
raises. Served (cold, `81a9bb5ec`):

| | 2011-12 | 2014-15 |
|-|-|-|
| `Tenure` owned / use_right / other_tenure / rented_in | 5,371 / 915 / 240 / 138 | 4,876 / 563 / 98 / 97 |
| `PlotCertificate` True / False / NA | 457 / 4,913 / 1,294 | 298 / 4,578 / 758 |
| `TenureSystem` freehold / customary / NA | 182 / 82 / 6,400 | 56 / 122 / 5,456 |
| `SoilType` sandy / clay / hardpan / loam / other / NA | 4,706 / 1,019 / 623 / 307 / 7 / 2 | 4,054 / 783 / 334 / 451 / 4 / 8 |
| `Irrigated` True / False / NA | 583 / 6,026 / 55 | 379 / 5,179 / 76 |
| `SoilFertility` | NA (not asked) | NA (not asked) |

Answered but NA: `TenureSystem` for an attestation de vente, another document
or none (EHCVM precedent), and `Irrigated` for an "autre" source, non concerné
or manquant (2011-12: 31 autre rainy-season source and no contre-saison one,
14 rain with an autre contre-saison source, 8 non concerné in both, 2 non
concerné with an autre contre-saison source; 2014-15: 71 non concerné, all
parcels not worked this season, 2 autre, 2 manquant, 1 rain with an autre
second source). 2014-15 now serves all 5,634 parcels (the four with flag 9 and
no area carried no content before and were dropped by `dropna(how='all')`).
The two wave scripts gained colmap keys, so their registry pins were
recomputed.

**Site B and the strict read** (`scripts-agw-ngne/ecvma_strict.py`,
`plot_features(waves=['2011-12', '2014-15'])`, cold, private roots,
`LSMS_READ_STRICT=1` exported inside the script):

| tree | non-strict `NullReadWarning`s | strict |
|------|------------------------------|--------|
| control `107c44110` | 6 (Tenure, TenureSystem, PlotCertificate, SoilType, SoilFertility, Irrigated) | `NullReadError` on `Tenure` |
| `81a9bb5ec` (patch run `agwn-p1s`) | 1 (`SoilFertility`) | `NullReadError` on `SoilFertility` |
| `81a9bb5ec` + `SoilFertility: {type: str, optional: true}` (`agwn-p1o`, not committed) | 0 | passes (12,298 rows) |

**The acceptance "the six NullReadWarnings should go away" is met for five of
six.** `SoilFertility` cannot be filled: no ECVMA question asks it. The
`optional: true` that makes the strict read pass is not committed: `optional:`
is country-grain, and would disarm Site B for the EHCVM waves, which ask the
question (`s16aq20`); CLAUDE.md warns against using it to silence a wave (open
question 1).

### §11e Measurements (cold, private roots; base `8034b77db`, head `81a9bb5ec`)

- **Niger**, every table and the five extra requests: all frame-equal except
  `plot_features` and its subset requests (`@2018-19`: base columns equal, two
  added; `@2011-12,2021-22` and all waves: ECVMA rows added, EHCVM equal on base
  columns). ECVMA-only requests (cold and warm, single and both waves) equal
  the all-waves slice. Against the previous head `530a26f76`: four 2014-15 rows
  added, the 999,998 parcel's `Area` / `MeasuredArea`, nothing else in the area
  columns. `farm_size` 2011-12 2,302 households (median 3.94 ha), 2014-15 2,140
  (3.64 ha, total 13,697.70); `yield_kg` 5,070 and 4,062 rows (median 108.8 and
  252.0 kg/ha). Site Q lower tail 10 and 8 (unchanged).
- **Nigeria**: every table frame-equal except `people_last7days` (§11a; W1-W4
  dtype only) and `crop_production` (`percent_planted`).

### §11f Hashes (`hashprobe.py`, whole corpus)

| step | `_table_cache_hash` | `Wave._input_hash` | btf | fwimp |
|------|---------------------|--------------------|-----|-------|
| `530a26f76` -> `81a9bb5ec` | 50 / 559 (Niger 25, Nigeria 25) | 350 / 2,345 (Niger 100, Nigeria 250) | 0 / 45 | 0 / 38 |
| base `8034b77db` -> `81a9bb5ec` | 50 / 559 (Niger 25, Nigeria 25) | 350 / 2,345 (Niger 100, Nigeria 250) | 0 / 45 | 0 / 38 |

| **merged:** development `05f3ea86f` -> `e81b22ad9` | 50 / 559 (Niger 25, Nigeria 25) | 350 / 2,345 (Niger 100, Nigeria 250) | 0 / 45 | 0 / 38 |

Still Niger and Nigeria only, before and after the merge. Positive control as
in §8 (no-op in `df_data_grabber`: 559 / 2,315 / 45 / 11). `23ed12bbf` edits
CONTENTS and a test only. For the record, `81a9bb5ec` -> `e81b22ad9` (what
the merge brought in, development's own changes) moves 188 tables in eight
countries and 5 `framework_imports_fingerprint` values; none of it is this
lane's (steps `agwn-mprobe-05f3ea86f`, `agwn-mprobe-e81b22ad9`,
`scripts-agw-ngne/probe1.sh`).

### §11g Mutants (`scripts-agw-ngne/mutants2.py`, at `81a9bb5ec`): 17 of 17 killed

| mutant | killed by |
|--------|-----------|
| 2188 helper override removed | test_gh2188 |
| 2188 helper = `s4aq8` Yes, ignoring `s4aq6` | test_gh2188 |
| 2188 blank `s4aq9` served 0 | test_gh2188 |
| 2187 999998 decision's code changed | test_gh2187 |
| 2187 999998 not refused by the builder | test_gh2187 |
| 2187 EHCVM `MeasuredArea` takes `Area` (estimate fallback) | test_gh2187 |
| 2187 EHCVM reading used on an unflagged parcel | test_gh2187 |
| 2187 EHCVM `MeasuredArea` clamp removed | test_gh2187 |
| 2187 EHCVM flag 2 served True | test_gh2187 |
| 2187 2011-12 tenure by the French labels | test_gh2187 |
| 2187 2014-15 tenure map used for 2011-12 (swapped maps) | test_gh2187 |
| 2187 unknown code served NA instead of raising | test_gh2187 |
| 2187 "autre document" served False | test_gh2187 |
| 2187 "autre" water source counted as irrigation | test_gh2187 |
| 2187 2011-12 contre-saison sources ignored | test_gh2187 |
| 2187 2014-15 Irrigated False for every non-irrigation answer | test_gh2187 |
| 2187 2014-15 water question mis-wired in the wave script | test_gh2187 |

Across both rounds: 31 of 31 killed.

### §11h The merge and the merged tree

`git fetch` from a fresh clone of GitHub development
(`/local/job43405246/gh-dev-agwngne`, `05f3ea86f`, after #2239; no `git remote
add`), then `git merge --no-ff` -> `41d9b6e7b`. No textual conflict. On the
merged bytes: every `Independent Wave Leaves` script pin (plot_features and
plot_inputs, four waves each) matches its file, and Niger's Makefile is
unchanged since base, so its digest holds; `niger.py` and `nigeria.py`
compile; the `MeasuredArea` note is intact.

Tests on the merged tree (node, private roots, BLAS pinned, `--dist=loadfile`):
- `ac771a7e9`, empty root, 26 files (the lane's three, the Niger/Nigeria plot
  and labour neighbours incl. #2239's `test_plot_labor_keys_ehcvm.py`,
  `test_missing_codes`, `test_gh1983_review_fixes`, `test_schema_consistency`,
  `test_build_transform_hash`, ...): **975 passed, 12 skipped, 0 failed**.
- `23ed12bbf` (`scripts-agw-ngne/final_warm.sh`, step `agwn-fwarm-23ed12bbf`):
  cold-built Niger `plot_features` (24,711 rows), Nigeria `people_last7days`
  (129,817) and `crop_production` (66,090) in an empty private root, then the
  lane's 13 files incl. the warm-gated served-count pins (`SECTION_1_SERVED`,
  `SERVED`, `SB_POSITIVE_2024Q1`, the gh1944 warm slice) with `-rs`:
  **317 passed, 0 skipped, 0 failed**. (The step's `rc=1` is the script's
  closing `grep -c ^SKIPPED`, which exits 1 on a count of 0.)
- `23ed12bbf`, empty private root, the widened list of 552 files (every test
  file naming Niger / Nigeria or a touched table or module, as in §9;
  `scripts-agw-ngne/wide_files_merged.txt`, step `agwn-wide-23ed12bbf`, `-n 7`):
  **17,578 passed, 1 failed, 2,957 skipped, 8 xfailed** in 54 min. The one
  failure is `test_table_structure.py::TestCachePopulation::test_at_least_one_country_has_cached_data`,
  which needs a warm root and fails on an empty root at base too (§9e).

Merge-tree (read-only) of the merged head (`41d9b6e7b`, and again at
`b50f5bb7f`) against the other 36 `origin/sweep/*` 2026-12-20/21 branches:
clean except `missing-code-decisions-20261221`
(`af2de5718`: the count line, theirs 155; resolution their count + 5 = 160),
and `crop-kg-20261221` (`a1538fa06`, then `386ad8bdc`) and `framework-20261220` (`e87340a2c`),
which conflict with development `05f3ea86f` itself (AGENTS.md, Burkina and
Ethiopia CONTENTS, `transformations.py`, their own ledger), not with this lane.
The merged Niger `missing_codes.yml` with missing-code-decisions holds 48
decisions; theirs touches no Section 1 field.

## §12 Third round: rulings of 2026-12-22 (on `20ab67060`)

Maintainer rulings on open questions 1-3 and coordinator decisions on 4-7,
each a new commit on `20ab67060` (no rebase):

| item | ruling / decision | commit |
|------|-------------------|--------|
| 2 | decode 2014-15 `AS01Q07` = 999 m^2 if it spikes (it does): tier B | `7080b7167` |
| 4 | `PlotCertificate` "autre document" -> NA, as EHCVM's "Autre" | `0782580e1` |
| 3 | `Irrigated` matched to EHCVM: non concerné False, an "autre" irrigation source True, manquant NA | `64940e869` |
| 1 | `SoilFertility` stays required; the warning and the strict failure documented; follow-up drafted (§12d) | `78a5a4b17` |
| 5 | the 51 owner-helpers keep `s4aq7`: disclosed in the PR body | ledger |
| 6 | 2018-19 GPS readings that look like m^2: no change; residual drafted (§12e) | ledger |
| 7 | the dead ECVMA absence code in `country.py`: left; residual list (§12f) | ledger |

### §12a 999 m^2 (`7080b7167`)

Raw, native read of `ECVMA2_AS1P1.dta` (`scripts-agw-ngne/explore10.py`,
`explore11.py`, 2026-12-22):
- **Spike.** `AS01Q07` = 999 on 39 of 5,634 parcels: the third most frequent
  value after 0 (1,535) and 999,999 (286); the most frequent other positive
  value is 5,000 (9). 998, 1,000 and 1,001 hold 0; 990-1,010 otherwise holds
  992, 997, 1,002 and 1,008 once each.
- **No label or questionnaire.** `AS01Q07` has no value labels (variable label
  "Superficie de la parcelle GPS (en mètre carré)"); the 2014 agriculture
  questionnaire's area columns print no code.
- **Where.** 38 of the 39 are on parcels flagged unmeasured (`AS01Q11` 2),
  where the field otherwise holds 0 (1,348) or 999,999 (251). All 39 are in
  grappes 75 (24 of its 25 unmeasured parcels, plus the measured one), 71 (10
  of 40 unmeasured; 29 hold 0, one 15,382) and 73 (4 of 10; four 999,999, two 0).
- **Not elsewhere.** No estimate field holds 999 (`AS01Q06`, `as01q08`), nor
  does 2011-12's GPS field. (`AS01Q08`, distance in km, and `AS01Q10`, minutes
  to the parcel, top out at 999 too; not cited as evidence, different fields.)

Decision: tier B, `AS01Q07` code 999, evidence kinds `issue` and `mass-point`
(twice). Count of the parcels: 39, of which 1 flagged measured (GRAPPE 75,
MENAGE 10, field 6, parcel 2; estimate 15,000 m^2), served until now as a
0.0999 ha reading, now its estimate, 1.5 ha, with `MeasuredArea` NA. The 38
others never reached a served value (the rule does not read GPS on an
unmeasured parcel). The builder raises on a 999 in the 2014-15 GPS field only
(`ECVMA_GPS_CODES`). **Curated decisions in the corpus: 36** (30 + 6); with
missing-code-decisions' 155 the second merger sets **161** (their count is
156 at `39b0ff367`, re-read later on 2026-12-22, so **162**: §12k).

### §12b `PlotCertificate` (`0782580e1`)

Code 4 "autre document" -> NA: 93 parcels in 2011-12, 58 in 2014-15 (raw
`as01q18` / `AS01Q15`). True / False / NA: 457 / 4,913 / 1,294 -> 364 / 4,913 /
1,387; 298 / 4,578 / 758 -> 240 / 4,578 / 816.

### §12c `Irrigated` (`64940e869`)

**Is "autre" an irrigation source?** Checked per question on the raw files
before mapping it (`explore10.py`; follow-up answered / parcels):

| question | "autre" | irrigation follow-ups | verdict |
|----------|---------|-----------------------|---------|
| 2011-12 contre-saison main, `as01q34a` 5 | 18 | method `as01q34b` 18/18, count `as01q35a/b` 18/18, sufficiency `as01q36` 18/18 (named sources: all; non concerné: 0 of 6,109) | irrigation source: True |
| 2011-12 contre-saison second, `as01q38a` 5 | 0 | -- | True by the row above (no instance) |
| 2011-12 rainy season, `as01q39` 6 | 43 | none asked in 2011 | not shown: NA unless another answer is a source (31) |
| 2014-15 main, `AS01Q31` 6 | 2 | method `AS01Q32` 0/2, count `AS01Q33A` 0/2 (as rain, 0/5,222; named sources 337/337); **sufficiency of water for irrigation `AS01Q34` 2/2, both "1" yes (rain 0/5,222; named sources 337/337)**; other source `AS01Q35` 0/2 | mixed: NA (2); open (§12k) |
| 2014-15 second, `AS01Q36` 5 | 2 | method `AS01Q37` 0/2 (named sources 48/48) | not shown: NA unless main is a source (1) |

Every "autre" is a water-source code (the lists separate eau de pluie,
autre, non concerné and manquant), so it is not an "other answer"; but only
the 2011-12 contre-saison one is shown to be irrigation. The 2014-15
`AS01Q34` row was added after the advisor's review (`scripts-agw-ngne/explore12.py`,
step `agwn-x12`): the first write-up cited only the skipped method and count
questions, though it had counted the sufficiency answer as evidence in
2011-12. For the two 2014-15 main-source "autre" parcels the routing is
mixed, and they stay NA pending the coordinator (§12k). EHCVM serves its
own "Wetland" (`harmonize_water` 5) as False, so an unverified "autre" is
not served True. **Reported to the coordinator: the ruling's True applies to
the 2011-12 contre-saison "autre" only; the other "autre" answers stay NA
(31 + 3 parcels).**

Counts (raw codes, per wave):
- 2011-12: non concerné in both seasons 8 (NA -> False); "autre" contre-saison
  16 (14 with rain, 2 with non concerné; NA -> True); rainy-season "autre" with
  contre-saison non concerné 31 (stays NA); manquant 0 deciding. True / False /
  NA 583 / 6,026 / 55 -> 599 / 6,034 / 31.
- 2014-15: non concerné 71 (NA -> False); "autre" main 2 and rain with an
  "autre" second source 1 (stay NA); manquant 2 (stay NA). 379 / 5,179 / 76 ->
  379 / 5,250 / 5.

### §12d Follow-up issue draft: a column not asked, per wave (ruling 1)

**Tier C** (framework enhancement; a design decision).

Title: `Schema: record a declared column as not asked in one wave, so Site B
and LSMS_READ_STRICT can tell "not asked" from "lost"`

Body:

> `optional: true` in `data_scheme.yml` is country-grain: it disarms Site B
> (the null-read audit in `_finalize_result`) for every wave of a country. An
> absence is often wave-grain. Two live cases:
>
> - **Niger `plot_features.SoilFertility`**, 2011-12 and 2014-15 (GH #2187).
>   Neither ECVMA agriculture questionnaire asks soil quality; the EHCVM waves
>   ask it (`s16aq20`). Every read that includes an ECVMA wave warns
>   `NullReadWarning` on `SoilFertility`, and under `LSMS_READ_STRICT=1` an
>   ECVMA-only read (`plot_features(waves=['2011-12','2014-15'])`) raises
>   `NullReadError`. Declaring the column optional makes it pass (measured,
>   cold, private root) but would silence Site B on the EHCVM waves too. Ruled
>   2026-12-22: it stays required, and the strict failure is documented.
> - **Niger `cluster_features.Latitude`, 2014-15**: the wave ships no geovariables
>   (`Niger/_/CONTENTS.org`); CLAUDE.md, "Known granularity mismatch", already
>   names this as what gates `LSMS_READ_STRICT=1` in CI.
>
> Wanted: a wave-grain statement that a column was not asked, carrying its
> evidence (the questionnaire, as an absent verdict does), which Site B reads
> so that the warning and the strict error are suppressed for that
> `(country, table, column, wave)` and for nothing else. Questions to settle:
> where it lives (a wave's `data_info.yml`, `data_scheme.yml`, or the
> coverage verdict file), what evidence it requires (C4, the questionnaire,
> as for `not-asked`), and whether `Feature()` and the coverage matrix read it.
> Pure reporting; the served frames do not change.

### §12e Residual issue draft: Niger 2018-19 GPS readings that look like square metres (decision 6)

**Tier B** (silent wiring: a value served in the wrong unit).

Title: `Niger 2018-19 plot_features: some s16aq47 GPS readings look like
square metres served as hectares (Area and MeasuredArea)`

Body:

> Found with GH #2187 (EHCVM `MeasuredArea`, which serves `s16aq47` on a parcel
> flagged measured under `Area`'s GH #327 clamp). Raw `s16a_me_ner2018.dta` /
> `s16a_me_ner2021.dta`, parcels flagged measured (`s16aq45` 1) with a reading
> (`scripts-agw-ngne/explore9.py`, 2026-12-21):
>
> | | 2018-19 | 2021-22 |
> |-|-|-|
> | flagged, with a reading | 6,017 | 4,590 |
> | reading > 100 ha | 22 | 0 |
> | reading > 1,000 ha (clamped to NA) | 8 | 0 |
> | reading <= 1,000 ha and > 1,000x the farmer's estimate | 26 | 1 |
> | reading / estimate, p99 | 27.7 | 17.6 |
> | reading, p99.9 (ha) | 2,615 | 25.4 |
>
> `Area` has served these readings since GH #167; `MeasuredArea` (GH #2187)
> now serves the same values. Served `MeasuredArea` max: 776.29 ha (2018-19)
> against 37.73 (2021-22). This is the pattern GH #1531 documents for Togo,
> Benin and Guinea-Bissau (and Benin records as "`s16aq47` holds two scales"),
> but #1531 explicitly leaves Niger out ("a policy chosen here is not copied
> into them without its own measurement"). Niger needs its own: whether the
> 2018-19 export mixes m^2 into the hectare field, which rows (a row test
> against the farmer's own estimate, not a threshold), and what `Area`,
> `MeasuredArea` and `yield_kg` should serve. Not changed in #2187.

### §12f Residuals (not this PR)

- `country.py`'s Niger ECVMA absence proof (`_owned_mixed_wave_absences`'s
  Niger branch, `_niger_ecvma_plot_features_answer`) is dead on the shipped
  config, and the country compiler `_/plot_features.py`'s docstring still
  says the ECVMA waves are deferred (editing it moves the sha the proof
  pins). Remove both together; `country.py` is outside this lane.
- The two issue drafts above (§12d tier C, §12e tier B).
- `.coder/coverage/latest.csv` still grades Niger `plot_features` 2011-12 /
  2014-15 `absent` (a generated snapshot; `make matrix`).
- #2184's Nigeria CONTENTS paragraph: corrected here, after the merge of
  `e4b80dc3b` (§13e), since this PR now merges second.
- Disclosed, not a residual: the 51 W5 members who both operate and help in a
  business keep their own `s4aq7` hours; their `s4aq9` (1,003 hours) is not
  added (coordinator decision 5, 2026-12-22).

### §12g Measurements (cold, private roots, node n0228; steps `agwn-r3meas`, `agwn-r3dev`)

`meas3.sh r3` at `78a5a4b17`: every Niger table cold in a fresh root, plus
the ECVMA-only and mixed `plot_features` requests; compared with the base
(`8034b77db`) and round-2 (`81a9bb5ec`, `ner-h2-all`) pickles of the same
job; `ner_r3.py` for the counts.

**Round 3's own change (round-2 head `81a9bb5ec` -> `78a5a4b17`,
`plot_features`).** Index and columns equal; the EHCVM rows equal. Cells
moved, all 2011-12 / 2014-15:

| column | 2011-12 | 2014-15 | what |
|--------|--------:|--------:|------|
| `Area` | 0 | 1 | 0.0999 -> 1.5 ha (the measured 999 parcel) |
| `MeasuredArea` | 0 | 1 | 0.0999 -> NA |
| `PlotCertificate` | 93 | 58 | True -> NA ("autre document") |
| `Irrigated` | 24 | 71 | NA -> True 16, NA -> False 8; NA -> False 71 |

Served counts at `78a5a4b17` (all as predicted from the raw codes, §12b-c):

| | 2011-12 | 2014-15 |
|-|--------:|--------:|
| `Irrigated` True / False / NA | 599 / 6,034 / 31 | 379 / 5,250 / 5 |
| `PlotCertificate` True / False / NA | 364 / 4,913 / 1,387 | 240 / 4,578 / 816 |
| `Area` from GPS / estimate / NA | 3,142 / 3,448 / 74 | 3,706 / 1,820 / 108 |
| flagged measured with no reading | 136 | 209 |
| `Area` median, max (ha) | 1.00, 98.40 | 1.17, 98.99 |

`farm_size` 2014-15: 2,140 households, median 3.64 ha, total 13,697.70 ->
13,699.10 ha (+1.40, the one parcel); 2011-12 and the EHCVM waves unchanged.
`yield_kg(crop_production, plot_features)` rows and medians per wave unchanged
(5,070 / 108.8, 4,062 / 252.0, 2,059 / 39.3, 5,546 / 233.7);
`crop_production` frame-equal. `attrs['missing_codes']` on `plot_features`:
tier B 2,040 -> 2,079 cells (+39, the 999s), 6,700 -> 6,739 in all.
Site Q's lower-tail `Area` counts on ECVMA-only reads: 10 (2011-12) and 8
(2014-15), unchanged. Site B: each ECVMA read warns once, `SoilFertility`.
**Strict ECVMA-only read** (`ecvma_strict.py strict`, `LSMS_READ_STRICT=1`,
`plot_features(waves=['2011-12','2014-15'])`, warm root of the step): raises
`NullReadError` on `SoilFertility` ("100% NULL across all 12,298 row(s)"),
the known, documented failure of ruling 1.
Warm Niger tests in that root (7 files, `-rs`): 211 passed, 0 skipped.

**The lane alone, on development (`agwn-r3dev`: Niger cold at development
`05f3ea86f`, compared with `78a5a4b17`).** Every Niger table and request other
than `plot_features` is frame-equal (26 of 27 compared). `plot_features` adds
the 12,298 ECVMA rows and the `MeasuredArea` / `GPSMeasured` columns; its
EHCVM rows equal development's on development's columns (`plot_features@2018-19`
and the 2021-22 half of `@2011-12,2021-22`: no common column changed).
**Development alone** (base `8034b77db` -> `05f3ea86f`): `household_roster`
(`Age`), `household_characteristics` and `plot_labor` (`Derivation`, one
`PersonDays`) move and `plot_features` is equal. Those are the differences a
base -> `78a5a4b17` comparison also shows; none is this lane's.

### §12h Hashes (`hashprobe.py`, whole corpus; step `agwn-r3probe`, `probes3.sh`)

| comparison | `_table_cache_hash` | `Wave._input_hash` | btf | fwimp |
|------------|--------------------:|-------------------:|----:|------:|
| round-2 head `e81b22ad9` -> `78a5a4b17` | 25 / 559 (Niger 25) | 100 / 2,345 (Niger 100) | 0 / 45 | 0 / 38 |
| development `05f3ea86f` -> `78a5a4b17` | 50 / 559 (Niger 25, Nigeria 25) | 350 / 2,345 (Niger 100, Nigeria 250) | 0 / 45 | 0 / 38 |
| positive control: `78a5a4b17` -> + no-op in `niger.plot_features_for_ecvma` | 25 / 559 (Niger 25) | 100 / 2,345 (Niger 100) | 0 / 45 | 0 / 38 |

| **merged tree**: development `568143654` -> merge `2674e2434` (step `agwn-r3mprobe`, `probe_merged3.sh`) | 50 / 559 (Niger 25, Nigeria 25) | 350 / 2,345 (Niger 100, Nigeria 250) | 0 / 45 | 0 / 38 |
| positive control: `2674e2434` -> + no-op in `niger.plot_features_for_ecvma` | 25 / 559 (Niger 25) | 100 / 2,345 (Niger 100) | 0 / 45 | 0 / 38 |

(30 wave keys are `None` on both sides in every comparison.) Development's
`_build_registry.py` changes (#2225: the Make-digest and cache-callable
exclusions) leave the lane's footprint as it was: Niger and Nigeria only. Round 3 moves
Niger only, every Niger table and wave (`niger.py` and `missing_codes.yml` are
in every Niger hash), and nothing in any fingerprint. Against development the
lane still moves Niger and Nigeria only. The no-op shows the probe sees a
`niger.py` edit; the corpus-wide control of rounds 1-2 (`df_data_grabber`,
559 / 2,315 / 45 / 11) is not repeated.

### §12i Mutants (`scripts-agw-ngne/mutants3.py`, at `78a5a4b17`): 17 of 17 killed

Config-only tests (`test_gh2187_niger_ecvma_plot_features.py`, plus
`test_gh1983_review_fixes.py` for the decision file); each mutant restores the
file after its run.

| mutant | what it reverts or breaks | result |
|--------|---------------------------|--------|
| 999-decision-off | the 999 decision names 998 | KILLED |
| 999-decision-removed | the 999 entry deleted | KILLED |
| 999-guard-removed | `ECVMA_GPS_CODES = {}` | KILLED |
| 999-guard-on-estimates | the 999 guard also on the estimate | KILLED |
| 999-guard-every-wave | the 999 guard on 2011-12's GPS too | KILLED |
| cert-autre-true | "autre document" True (round 2) | KILLED |
| cert-autre-false | "autre document" False | KILLED |
| irr-2011-nonconcerne-NA | 2011-12 non concerné NA (round 2) | KILLED |
| irr-2014-nonconcerne-NA | 2014-15 non concerné NA (round 2) | KILLED |
| irr-2011-dry-autre-NA | contre-saison "autre" NA (round 2) | KILLED |
| irr-2011-dry2-autre-NA | second contre-saison "autre" NA | KILLED |
| irr-2011-rain-autre-true | rainy-season "autre" True | KILLED |
| irr-2014-main-autre-true | 2014-15 main "autre" True | KILLED |
| irr-2014-second-autre-true | 2014-15 second "autre" True | KILLED |
| irr-2011-manquant-false | manquant served False (2011-12) | KILLED |
| irr-2014-manquant-false | manquant served False (2014-15) | KILLED |
| irr-2014-unasked-other-not-false | 2014-15 non concerné with no follow-up not False | KILLED |

Lane total: 48 of 48 killed (14 + 17 + 17).

### §12j The merge and the merged tree

`2674e2434` merges GitHub development `568143654` (cloned 2026-12-22 into
`/local/job43405246/gh-dev-agwngne2`; after #2246 and #2225, the cache lane's
GH #2079 script-wave stamp). No textual conflicts; `Niger/_/CONTENTS.org`
auto-merged. The missing-code-decisions lane has not landed (development's
count line is still 30), so the count here stays 36.

On the merged tree (node, private roots, BLAS pinned, `LSMS_BUILD_WORKERS=1`):
- `final_warm2.sh` (step `agwn-r3fw-2674e2434`): Niger `plot_features`
  (24,711 rows), Nigeria `people_last7days` (129,817) and `crop_production`
  (66,090) cold-built in a fresh root; the lane's 13 test files on that root
  with `-rs`: **329 passed, 0 skipped, 0 failed**.
- Same step: Niger `plot_features` under `LSMS_BUILD_BACKEND=make` in a
  second fresh root equals the default build (`assert_frame_equal`, 24,711
  rows). Development's #2079 requires a parent-supplied stamp on every
  script-path wave parquet; the two ECVMA wave scripts build under it.
- The widened list (556 files: round 2's 552 plus four of development's
  cache-lane tests `test_gh2079_script_wave_stamp.py`,
  `test_gh1069_dvc_cache_path_precedence.py`, `test_gh1040_wave_read_gates.py`,
  `test_gh1196_wave_parquet_routes.py`), empty root, twice (`wide.sh`; steps
  `agwn-r3wide-2674e2434`, 4 workers, 3 h 53 min, and
  `agwn-r3wide8-2674e2434`, 8 workers, 2 h 06 min, run in parallel on a busy
  node):

  | run | passed | failed | errors | skipped | xfailed |
  |-----|-------:|-------:|-------:|--------:|--------:|
  | 4 workers | 17,765 | 5 | 4 | 2,964 | 8 |
  | 8 workers | 17,750 | 7 | 18 | 2,963 | 8 |

  `/local` on n0228 (901 GB, shared by every lane on the node) filled during
  both runs: every failure and error other than `TestCachePopulation` shows
  `[Errno 28] No space left on device`, `sqlite3.OperationalError: database
  or disk is full`, a missing blob that could not be written, or a 180 s
  subprocess timeout, in `test_purchase_gap_valuation` (18 errors),
  `test_ehcvm_crop_production_condition` (Benin, Togo, Senegal, Burkina,
  CotedIvoire), `test_country_cache_dependencies` (stage-consolidation),
  `test_gh1455_no_cache_reducer` (Togo), `test_togo_2021_wave`,
  `test_gh1707_served_corrections` (Mali) and `test_a5_sale_above_harvest`
  (Nigeria: `crop_production.py` died on ENOSPC writing its DVC runtime
  state). The two runs' failure sets do not overlap except
  `TestCachePopulation`. Rerun of those eight files on the merge, empty
  roots, after space returned (steps `agwn-r3rerun-2674e2434`,
  `agwn-r3rerunb-2674e2434`): **499 passed, 1 failed, 2,738 skipped** (293 +
  206 passed; every skip is in the first set, and the same 2,738 skip at
  development); the one is
  `TestCachePopulation::test_at_least_one_country_has_cached_data`, which
  needs a warm root and fails identically at development `568143654` (step
  `agwn-r3rerun-568143654`: 293 passed, 2,738 skipped, the same 1 failed).
  Checked by test id from the three `junit.xml` files, not by totals: 33 ids
  failed or errored in either wide run; in the reruns 32 of them passed (none
  skipped) and the 33rd is `TestCachePopulation`.

  The final head `bb31771e7` changes only ledger and Niger `CONTENTS.org`
  text over the tested merge. Nine files that open a country's
  `CONTENTS.org` or carry this lane's curated count, run at `bb31771e7`,
  empty root (step `agwn-r3cont-bb31771e7`: `test_ehcvm_7day`,
  `test_no_build_input_in_contents_org`, `test_no_c1_controls_in_curated_labels`,
  `test_categorical_mapping_resolution`, `test_cache_hash_invalidation`,
  `test_catalog`, `test_niger_2014_15_extension_key`,
  `test_gh2187_niger_ecvma_plot_features`, `test_gh1983_review_fixes`):
  **513 passed, 3 skipped** (the two warm-gated #2187 served tests, which
  passed warm at the merge, and the import-root assertion that needs
  `LSMS_EXPECTED_ROOT`).

  **Node incident, for the other lanes on n0228.** My two wide runs wrote
  about 19 GB each into `/local/job43595150/data/` while other lanes were
  building, and `/local` filled. Step times (`sacct`): `agwn-r3wide` 06:13 to
  10:07, `agwn-r3wide8` 07:25 to 09:32 (2026-12-22, PST). A step of another
  lane on n0228 that failed with ENOSPC, "database or disk is full" or a
  timeout between about 07:25 and 09:32 (at the outside 06:13 to 10:21) may
  owe it to this, not to its code. At 10:21 I removed the two roots and an
  older one of mine (`agwn-wide-23ed12bbf`, 19 GB): `/local` 80% used, 172 GB
  free. My older roots still on the node: about 56 GB of data roots
  (`agwn-fs-*`, `agwn-tf-*`, `agwn-ws-*-combo`), about 1.3 GB per work
  clone, and the 1.5 GB of measurement pickles in `meas-agwn/`.

  **CPU cap.** From 09:36 to 10:07, and for 13 s at 10:09, my steps held 13
  CPUs against the lane's 12: `agwn-r3wide` (4), the two reruns (4 + 4) and a
  1-CPU `df`/`du` step I had started at 09:33 and stopped at 10:09.

Merge-tree (read-only, `git merge-tree --write-tree`) of `2674e2434` against
the 44 other `origin/sweep/*` branches committed since 2026-12-19: clean
except
- `missing-code-decisions-20261221` (`124512f18` at that time):
  `tests/test_gh1983_review_fixes.py`, the count line only (theirs 155,
  ours 36);
- `followups-20261219`, `review-followups-20261219` and `framework-20261220`,
  which conflict with development `568143654` itself (rc 1 against it too).

Re-run at `bb31771e7` (the final head) against the 48 other sweep branches
committed since 2026-12-19: the same four, and nothing else.
missing-code-decisions is now `39b0ff367` (count line 156, line 391); the
other three still conflict with development `568143654` itself.


### §12k Stop-questions for the coordinator (round 3)

1. **The "autre" split (ruling 3).** The ruling's test was "an irrigation
   SOURCE, not 'other answer'". Every ECVMA "autre" is a water-source code,
   so on that reading all of them are True. This branch applied a stricter
   test, "shown by the wave's own routing to be irrigation", and serves True
   only for 2011-12's contre-saison "autre" (16 parcels newly True). It keeps
   NA for 34 parcels: 31 2011-12 rainy-season "autre" (no follow-up is asked
   of the rainy-season source) and 3 in 2014-15 (the 2 main-source "autre",
   whose routing is mixed: method and count skipped as for rain, but
   "enough water for irrigation?" asked and answered yes, which rain never
   is; and 1 rain parcel with an "autre" second source, whose method
   question is skipped). Flipping all 34: `Irrigated` 2011-12 599 / 6,034 /
   31 -> 630 / 6,034 / 0; 2014-15 379 / 5,250 / 5 -> 382 / 5,250 / 2 (the two
   manquant). A one-line change in `_ecvma_irrigated` (`rain.isin(water +
   [6])`, `main.isin(water + [6])`, `second.isin(water + [5])`) plus the three
   test rows the mutants `irr-2011-rain-autre-true`,
   `irr-2014-main-autre-true` and `irr-2014-second-autre-true` pin.
2. **Count pin.** 36 here; missing-code-decisions has not landed. Its count
   line moved during the session: 155 at `af2de5718` and `124512f18`, **156 at
   `39b0ff367`** (`tests/test_gh1983_review_fixes.py:391`, re-read at the end
   of round 3), so the second merger sets **162** (156 + 6), not 161.
3. **The two issue drafts** (§12d tier C, §12e tier B) are for the
   coordinator to file; neither duplicates an open issue (read-only searches,
   2026-12-22: #1531 covers EHCVM GPS units in Togo, Benin and Guinea-Bissau
   only and excludes Niger; no open issue records a per-wave "not asked").
   §12e's figures: `out/agwn-explore4/explore9.json` (raw `s16aq45`,
   `s16aq47`, `s16aq09a/b`); the `MeasuredArea` maxima (776.29, 37.73) from
   `out/agwn-m2-ner/ner_extra2.json` (round 2; the EHCVM rows are unchanged
   since).
4. **Development has moved.** GitHub `development` is `98a72e59d` (`git
   ls-remote`, 2026-12-22 about 10:20; PRs #2244 Ethiopia follow-up and #2235
   AgW framework-small, 25 commits); the merge commit `2674e2434` is of
   `568143654`. `git merge-tree --write-tree 98a72e59d bb31771e7`: clean.
   It touches this lane's tables: #2184 serves Nigeria's
   `people_last7days` work flags `boolean` by a canonical cast in
   `data_info.yml` (no Nigeria file changes), and it edits
   `tests/test_a5_sale_above_harvest.py` (Nigeria `crop_production`),
   `country.py` and `transformations.py`. Not re-merged and not tested
   together: the brief asked for one merge of `31eea084a` or later, and that
   is done. Say if a second merge and a Nigeria rerun are wanted.
5. **Node incident**: §12j. Other lanes' n0228 failures between 07:25 and
   09:32 may be my disk use; I ran 13 CPUs for 31 minutes against a cap of
   12.

## §13 Fourth round: the coordinator's message of 2026-12-22 (after `52035832f`)

1. Merge GitHub development `e4b80dc3b` (#2244, #2235, #2237, #2245,
   #2243); rerun the Nigeria and Niger lane tests on the merge, warm, in a
   private root, as a targeted list, with the make-backend check.
2. The "autre" split goes to the maintainer; keep the stricter reading as
   built, with the one-line change ready.
3. The count line stays 36; whichever of #2248 and this PR merges second
   sets 162 (PR body).
4. Disk: remove my old data roots and work clones on n0228 (keep the
   measurement files); keep each step's data root under ~10 GB and delete
   it at the step's end; never point a wide run at the shared `/local`;
   record the window.
5. Report the head and the PR body with title, ready to post.

### §13a Disk: the incident window, and the cleanup

**Window: 2026-12-22, 07:25 to 10:21 PST, node n0228.** From 07:25 (my
8-worker wide run `agwn-r3wide8-2674e2434` starting beside the 4-worker
`agwn-r3wide-2674e2434`, which had run since 06:13) until 10:21 (when I
removed their roots), my steps were writing up to about 19 GB each into
`/local/job43595150/data/`, and `/local` filled. A failure of another lane's
step on n0228 in that window showing `[Errno 28] No space left on device`,
`sqlite3.OperationalError: database or disk is full`, a missing blob that
could not be written, or a subprocess timeout should be read as possibly
caused by this, not by that lane's code; rerun it before attributing it.
Details and step times: §12j.

Cleanup (step `agwn-clean2`, 11:46 to 11:59): every directory of mine under
`/local/job43595150/{data,work,xdg,tmp,mpl}/agwn-*` removed, 331 in all
(every earlier round's data roots, about 56 GB, and the work clones); kept
`/local/job43595150/meas-agwn/` (1.5 GB), whose pickles the ledger cites.
`/local` afterwards: 55% used, 388 GB free.

From here on: targeted lists only; each step prints its root size and
deletes its root(s) at the end (`final_warm3.sh`, `autre_check.sh`).

### §13b The merge (`a97ea944e`)

`a97ea944e` merges GitHub development `e4b80dc3b` (the commit already in the
mirror; full hash `e4b80dc3b25a13f81072b9b7e94f74005cb04a21`, equal to
`git ls-remote` of GitHub `development` on 2026-12-22). No textual
conflicts; `Nigeria/_/CONTENTS.org` and `lsms_library/data_info.yml`
auto-merged. What it brings that touches this lane:
- `data_info.yml`: `plot_features` index gains `season` (GH #2097), with
  sentinel `unknown_season` at `Feature()` assembly; `Country` frames keep
  their native index, so Niger's served frame is unchanged by it.
- `data_info.yml`: the `people_last7days` work flags are `bool` (GH #2184,
  a canonical cast; Nigeria's own scheme already declares them `bool` here,
  #2188).
- `tests/test_a5_sale_above_harvest.py` pins Nigeria `crop_production`
  sale-above-harvest counts (2011Q1, 2013Q1).
- `country.py`, `transformations.py` (crop disposition, metrology).
The count line in `tests/test_gh1983_review_fixes.py` stays 36.

### §13c Tests on the merge (targeted, warm, private root)

Step `agwn-r4fw-a97ea944e` (`final_warm3.sh`; node n0228, 4 CPUs, private
root, BLAS pinned, `LSMS_BUILD_WORKERS=1`, `--dist=loadfile`):

- Built first, default backend, in the step's root: Niger `plot_features`
  24,711 rows, index `(i, t, v, plot_id)` (unchanged: #2097's `season` is a
  `Feature()` sentinel, not a Country level); Nigeria `people_last7days`
  129,817 and `crop_production` 66,090 (both as at `2674e2434`); Niger
  `people_last7days` 125,294 (for #2184's served test).
- The lane's targeted list, `scripts-agw-ngne/lane_r4.txt` (34 files: the
  31 of round 3's focus list plus `test_gh1045_nigeria_crop_months`,
  `test_gh844_nigeria_harvest_value`, `test_gh1433_nigeria_crop_lines`):
  **1,285 passed, 2 skipped, 0 failed**. Both skips are
  `test_feature_canonical_index.py:890`, which needs three countries'
  `crop_production` / `plot_inputs` caches warm (only Nigeria's is).
- The merged-in tests that touch Niger or Nigeria,
  `test_a5_sale_above_harvest`, `test_gh2184_work_flag_dtype` and
  `test_gh2016_metrology_provenance`, with `-k 'not served or Niger'`
  (other countries' served parameters deselected, to keep the root small):
  **70 passed, 0 skipped**, including `TestServed::test_the_counts_are_pinned[Nigeria]`,
  `test_the_screen_ran_and_every_declaration_matches[Nigeria]` and
  `test_served_flags_are_boolean[Niger]` / `[Nigeria]`.
- Make backend: Niger `plot_features` under `LSMS_BUILD_BACKEND=make` in a
  second fresh root, 24,711 rows, `assert_frame_equal` to the default
  build: **MAKE == DEFAULT**.
- Root sizes: 260 MB after the builds, 709 MB at the end; the make root
  13 MB. Both deleted at the step's end (`roots removed: yes`).

Merge-tree (read-only) of `a97ea944e` against the 48 other
`origin/sweep/*` branches committed since 2026-12-19 (remote-tracking refs
refreshed with `git fetch origin`, the mirror): conflicts only with
- `missing-code-decisions-20261221` (`ac162985a`): the count line (theirs
  156, ours 36; the second of #2248 and this PR sets 162);
- `followups-20261219`, `review-followups-20261219`, `framework-20261220`
  and `agw-participation-note-20261221`, which conflict with development
  `e4b80dc3b` itself (rc 1 against it; the last in
  `Mali/2021-22/_/mapping.py`).
Commits after `a97ea944e`: this ledger, and a dated correction in Nigeria
`CONTENTS.org` (§13e).
Not re-measured this round (not asked): the hash stash-probe and the cold
base-vs-head counts; the code under test is the lane's `78a5a4b17` code on
development `e4b80dc3b`.

### §13d The "autre" patch, ready (not committed)

`scripts-agw-ngne/autre_all_true.patch` (applies cleanly at `a97ea944e`):
`_ecvma_irrigated` reads 2011-12 rainy-season "autre" (as01q39 6), 2014-15
main-source "autre" (AS01Q31 6) and 2014-15 second-source "autre" (AS01Q36
5) as True; the three test rows that pin NA flip to True, and the served
pins move to `Irrigated` 2011-12 (630, 6,034, 0) and 2014-15 (382, 5,250,
2). The docstring and `Niger/_/CONTENTS.org` would need their "autre"
paragraphs rewritten in the same commit.

Verified (step `agwn-r4autre-a97ea944e`, `autre_check.sh`: the patch applied
in that step's own clone of `a97ea944e`, Niger `plot_features` cold-built in
a private root, root deleted at the end, 22 MB): `Irrigated` 2011-12 True /
False / NA 630 / 6,034 / 0, 2014-15 382 / 5,250 / 2, the counts the
stop-question gave; `tests/test_gh2187_niger_ecvma_plot_features.py` with
the patch: 106 passed, 0 skipped (its served pins ran on that build).

### §13e #2184's Nigeria CONTENTS paragraph, corrected (round 4)

#2235 (framework-small) landed with the #2184 entry in `Nigeria/_/CONTENTS.org`
("the four work flags are served Boolean"), and `a97ea944e` merged it, so
this PR merges second and owns §6 item 8. Read against this branch: the entry
says Nigeria's `data_scheme.yml` declares the flags `float` (here `bool`,
lines 917-924), that the build writes floats (here nullable Boolean in every
wave, #2188) and that no Nigeria hash or parquet moves (here every one does,
§12h). Rather than delete #2184's measured evidence, a dated "Correction,
2026-12-22" paragraph under it names the three statements, points at the
#2188 entry's /Dtype/ and /Cost/, and says what still holds (the canonical
cast; the served `boolean` dtype and the W1-W4 values). `CONTENTS.org` is not
a build input; tests below.

Step `agwn-r4cont-009611631` (`contents4.sh`, empty private root, deleted at
the end, 982 MB): the nine files of round 3's CONTENTS check
(`contents_r3.txt`) plus `test_gh2184_work_flag_dtype`,
`test_metric_decimal_comma` and `test_gh2188_nigeria_w5_work_flags`, served
tests deselected (`-k 'not served'`; they ran warm on `a97ea944e`, §13c):
**600 passed, 1 skipped** (the opt-in `LSMS_EXPECTED_ROOT` import check).

## §14 Fifth round: the review of PR #2271 (dispatch `f6343218`, REQUEST_CHANGES) and #2248

The coordinator's message (2026-12-22): address every finding; the
maintainer's ruling on "autre" is "only where the routing shows it, as
built" (34 parcels stay NA, `autre_all_true.patch` not applied); merge
GitHub development `eae55b123` (#2248), write the count pin as 162 after a
`load_decisions` recount, check #2248's `missing_codes.yml` edits against
this lane's; rerun the lane's tests and #2248's `test_missing_codes.py`
warm on the merge (private root under 10 GB) and probe the hashes against
`eae55b123`.

### §14a Findings, one commit each

| finding | what was wrong | fix | commit |
|---------|----------------|-----|--------|
| F1 (medium) | nothing failed with `SoilFertility: {type: str, optional: true}` in Niger's scheme | `test_soil_fertility_stays_required`, through `country._required_scheme_columns` | `fa1838f13` |
| F3 (low) | two `percent_planted` mutants (the builder dropping the column; 100 on Farm-level rows) were killed only by the warm served pin | two synthetic tests through `crop_production_for_wave` (annual lines 60 / 70 / unmatched NA, a tree frame and a Farm-level sale row NA) | `e97a7f92d` |
| F2 (low) | Nigeria CONTENTS said `s4aq8` is skipped where `s4aq6` is Yes | only the farm pair is skipped; corrected in place (this lane's own entry, dated) | `ee29a9da6` |
| F4 (low) | Niger CONTENTS "94 of 4,296"; "(64 and 105)" | 92 of 4,296 (Farm-level rows excluded); 64 and 67, 38 of the 105 being the 999 m^2 code now decoded; why 94 was written (the four flag-9 parcels not yet served) is the review's attribution, not measured here | `2b4e4918b`, `c09ec9ea1` |
| F5 (low) | the `_ecvma_irrigated` docstring left out 2014-15's printed route of a main-source "autre" to Q1.34 | docstring and CONTENTS cite the printed routing and the ruling; served values unchanged | `103dba46c` |
| F6 (note) | Nigeria's four flags declared `float` change nothing | no change asked; none made | -- |

Measured for the fixes (raw files, `verify_r5.py` / `chk_r5.py`, private
roots, deleted at the end):
- F2, `sect4a_harvestw5`: `s4aq6` Yes -> `s4aq8` 51 Yes, 3,252 No, 0 blank;
  `s4aq6` No -> 377 Yes, 19,500 No, 0 blank; `s4aq10` Yes -> `s4aq11` blank
  4,133 of 4,133; `s4aq10` No -> 729 Yes, 18,318 No, 0 blank.
- F4, served tables at `ee29a9da6`, Farm-level rows excluded: 2011-12 5 of
  5,897, 2014-15 92 of 4,296 `crop_production` plot keys have no
  `plot_features` row (with Farm-level rows: 276 of 6,168 and 490 of 4,694,
  `final_warm5.sh`, which did not exclude them).  Positive GPS readings on
  parcels flagged unmeasured, passage 1: 2011-12 64 decoded (1,635 native,
  1,571 of them 999,999); 2014-15 67 decoded (356 native: 251 at 999,999,
  38 at 999).
- F5, the printed routing (`ecvma2_quest_agr_p1.pdf`, pypdf, pp. 7-8):
  Q1.31 "5= Eau de pluie ►1.35", "6=Autre ►1.34", "7=Non concerné►1.38";
  Q1.34 "Avec la source d'eau de 1.31, avez-vous eu suffisamment d'eau pour
  l'irrigation de cette parcelle au cours cette campagne? 1=Oui ►1.38
  2=Non"; Q1.35 "2=Non ►1.38"; Q1.36 "5=Autre ►1.38".  Data, by AS01Q31
  code: the four named sources (337 parcels) answer AS01Q32, AS01Q33A and
  AS01Q34; rain (5,222) none of the three; "autre" (2) AS01Q34 only, both
  1 (yes), so both skip AS01Q35 as the printed "1=Oui ►1.38" says; "non
  concerné" (71) none.  AS01Q36 5 (2 parcels): AS01Q37 0 of 2.

Mutants (`mutants5.py`, empty root, so the warm pins skip, as in the
credential-free unit tier): **3 of 3 killed** -- `soil-fertility-optional`
(1 failed), `percent-builder-drops-column` (2 failed),
`percent-100-on-farm-level` (1 failed).  Total for the lane: 51 of 51.

### §14b The merge (`25ad9f3fd`)

`eae55b123` is #2248 on top of `83c602e7f`.  One conflict, the count line in
`tests/test_gh1983_review_fixes.py`: written **162**, with the provenance
(44, + 111 for #2161, - 5 for item 10 in Niger, + 6 asset ages, + 6 for
#2187).  Recount on the merge with `missing_codes.load_decisions` over every
`*/_/missing_codes.yml`: **162** (Niger 46, Nigeria 11, ... ; `verify_r5.py`).
Niger and Nigeria `missing_codes.yml` and `CONTENTS.org` auto-merged.
Overlap: #2248 adds 22 Niger decisions (`ecvmaactif`, `ecvmaas2c/3b/3d/3e`,
`ecvmacoms07`, `ECVMA2_AS02CP1`, `ECVMA2_MS07P1`, `comprixcs07`, 2018-19
`s12`, 2021-22 `s16c`) and 11 Nigeria ones (W1-W2 sections 4a, 5a, 7b, 8,
11d, 11e) and removes none; none names a (file, variable) of this lane's
six (`ecvmaas1_p1_en` `as01q08`/`as01q09`, `ECVMA2_AS1P1`
`AS01Q06`/`AS01Q07`).  This lane adds no Nigeria decision.
GitHub development has since moved to `b2b59c8f1` (#2261, crop-kg; it
touches Niger and Nigeria `CONTENTS.org` and `transformations.py`):
`git merge-tree` with the head is clean.  Not merged (not asked).

### §14c Tests on the merge (warm, private root)

Step `agwn-r5fw-25ad9f3fd` (`final_warm5.sh`, 4 CPUs, root 3.5 GB at most,
deleted at the end): Niger `plot_features` 24,711, Nigeria
`people_last7days` 129,817, Nigeria `crop_production` 66,090, Niger
`people_last7days` 125,294 and Niger `crop_production` 49,042 rows,
built in the root first, so every warm-gated pin runs.
- the lane's 34 files (`lane_r4.txt`, which holds `test_missing_codes.py`
  and `test_gh1983_review_fixes.py`): **1,288 passed, 2 skipped**, 0 failed
  (the 1,285 of round 4 plus the three new tests).  `test_missing_codes`
  83 passed, `test_gh1983_review_fixes` 41, `test_gh2187` 107,
  `test_gh2179` 14, `test_gh2188` 13.  The two skips are
  `test_feature_canonical_index.py:890` (fewer than three countries'
  `crop_production` / `plot_inputs` caches warm), as in round 4.
- #2248's tests that name Niger or Nigeria (`merged_r5.txt`:
  `test_gh1529_niger_3e_cycle_area`, `test_gh2060_niger_ecvma_asset_pairs`,
  `test_niger_crop_survey_kg`, `test_gh1288_nigeria_nonfood_sources`):
  **90 passed**, 0 skipped.
- Niger `plot_features` under `LSMS_BUILD_BACKEND=make` in a fresh root:
  24,711 rows, **MAKE == DEFAULT**.
Step `agwn-r5unit-25ad9f3fd` (empty root, 3.1 GB, deleted): the four
touched files data-free, 242 passed, 3 skipped (the warm pins).
At the head `103dba46c` (docstring and CONTENTS only over the merge), step
`agwn-r5probe-103dba46c`: the four touched files data-free, 170 passed,
5 skipped (the warm pins).
At `f8dab5240` (CONTENTS wording and ledger over `103dba46c`), step
`agwn-r5cont-f8dab5240` (`contents5.sh`, empty root, 3.8 GB, deleted): the
files that open a CONTENTS.org or pin the curated count (`contents_r5.txt`:
round 4's twelve plus `test_gh2179`), served tests deselected: **612
passed, 1 skipped** (the opt-in `LSMS_EXPECTED_ROOT` import check), 0
failed.  The same list at `a466f59db`: 612 passed, 1 skipped.

### §14d Hashes, development `eae55b123` -> head `103dba46c`

Step `agwn-r5probe-103dba46c` (`probe_r5.sh`, `hashprobe.py` over the whole
corpus; empty root, 3.1 GB, deleted):

| comparison | `_table_cache_hash` | `Wave._input_hash` | btf | fwimp |
|------------|--------------------|--------------------|-----|-------|
| development `eae55b123` -> head `103dba46c` | 50 of 563 (Niger 25, Nigeria 25) | 350 of 2,365 (Niger 100, Nigeria 250; 30 `None` both sides) | 0 of 47 | 0 of 38 |
| head -> head + no-op in `niger.plot_features_for_ecvma` (positive control) | 25 of 563 (Niger) | 100 of 2,365 (Niger) | 0 | 0 |

The same 50 / 350 / 0 / 0 as against every earlier development base (§12h,
§13), and as the review measured `e4b80dc3b` -> `c7b313166`.  The F5
docstring edit should move every Niger hash against `c7b313166` (the file
is hashed by bytes); that is expected, not probed.  Against development it
adds nothing: every Niger hash already moves there.  0 errors either side.
Commits after `103dba46c`: a Niger CONTENTS wording fix (`c09ec9ea1`) and
this ledger, neither a build input.

### §14e F5, for the coordinator (no change made; recommendation: keep as built)

What F5 adds is narrow.  The PR body the maintainer ruled on already said
the two 2014-15 main-source "autre" parcels answer the irrigation-
sufficiency question (AS01Q34, both yes) and skip the method and count
questions, as rain does; the ruling kept them NA with the rest of the 34.
F5 adds only that those skips are PRINTED in the questionnaire (Q1.31
"6=Autre ►1.34"; Q1.36 "5=Autre ►1.38"), not just observed: the pattern is
the instrument's design, not enumerator behaviour.  As built follows the
ruling's count (34 NA).

Question, only if the ruling was given without F5 in view: does the printed
route of a main-source "autre" to Q1.34 change it for those 2 parcels?
Recommendation: no, keep as built.  The printed routing is mixed in the same
way the data were: it sends "autre" to the sufficiency-for-irrigation
question, which rain never reaches, and past the method and count
questions, which every named source answers.  That is the reasoning the
committed docstring gives (`103dba46c`).  If the answer is yes:
`Irrigated` 2014-15 379 / 5,250 / 5 -> 381 / 5,250 / 3; the change is
`main.isin(water + [6])` in `_ecvma_irrigated`, its docstring paragraph,
one test row (the mutant `irr-2014-main-autre-true` becomes the rule), the
2014-15 served pin in `test_gh2187`, and the Niger CONTENTS bullet and
table.  The second-source "autre" (1 parcel) and 2011-12's 31 rainy-season
"autre" stay NA either way.

### §14f Disk and compute

Steps this round: `agwn-r5unit` (4 CPUs), `agwn-r5fw` (4), `agwn-r5chk`
(2), `agwn-r5probe` (4), `agwn-r5cont` twice (4 each); at most 10 CPUs at
once.  Clean-up after the two `agwn-r5cont` steps: `agwn-clean5c`, no
`agwn-*` dir left, `/local` 55% used.  Every data root under
10 GB and deleted at its step's end (3.1 GB, 3.5 GB, 19 MB, 3.1 GB); work
clones and scratch dirs removed after (`clean5.sh`, step `agwn-clean5b`:
four clones of 1.3 GB; no `agwn-*` dir left; `/local` 55% used, 386 GB
free).  No wide run.  One failed step (`agwn-clean5`, `bash -c` not found
by `execve` under nsrun) ran nothing.  The merge-tree sweep below wrote one
temporary file under `/tmp` on the coordinator machine, removed at once.

Merge-tree (read-only, no fetch: the mirror's refs as they were) of the
head against the 51 `origin/sweep/*` branches committed since 2026-12-19:
conflicts only with `framework-20261220`, `review-followups-20261219` and
`followups-20261219`, each of which conflicts with development `eae55b123`
itself.  `missing-code-decisions` has merged; `agw-participation-note` no
longer conflicts.

## Draft PR body (unposted)

Title: AgW Nigeria-Niger: W5 work flags and helper hours, percent_planted, Niger ECVMA plot_features

```
Addresses #2188, #2179 and #2187 (maintainer rulings of 2026-12-21 and
2026-12-22, three rounds), with the fixes for this PR's first review. One
commit per ruled item or review finding plus small follow-ups, and four
merges of GitHub development (05f3ea86f, 568143654, e4b80dc3b, then
eae55b123 with #2248); no closing keywords.

### #2188 -- Nigeria W5 people_last7days (f73b7b5fa, e67ee7636, 0a2c2d5c9)
2024Q1's flags come from the seven-day questions: wage_work = s4aq4;
farm_work = s4aq10 or s4aq11; SOB_work = s4aq6 or s4aq8.  Any Yes is Yes, a
No needs both answers No, anything else is NA.  The four flags are nullable
Boolean in every wave, and Nigeria's scheme declares them bool (the
build-side half of #2184).
Second ruling ("read s4aq9"): a business helper (s4aq8 Yes, s4aq6 No) is
served their own hours, s4aq9, in SB_hrs.  2024Q1: exactly the 377 helpers'
cells move, 0 -> 9,544 hours (1-80, median 21); rows with SB_hrs > 0 go
3,303 -> 3,680; W1-W4: 0 cells.  Site Q's hours screen names none of them
(2024Q1 p90 56 before and after; threshold 5,600).
Disclosed (decision of 2026-12-22): the 51 members who run a business AND
help in another keep their own s4aq7 hours; their s4aq9 (1,003 hours in
all) is not added.
Cold, base 8034b77db: 2024Q1 wage_work households 3,842 -> 1,291 (2,555
leave, 4 join), farm_work +65, SOB_work +47; Industry non-null 7,703 -> 1,642
(served only where wage_work is True).  W1-W4: dtype only.
#2184 (now on development) recorded Nigeria's scheme as float and its build
as writing floats; a dated correction under that entry in Nigeria's
CONTENTS.org says both changed here, keeping #2184's measurement.

### #2179 -- Nigeria crop_production percent_planted (a928a15cc, cb60770d6)
New optional column: W4 s11fq1 / W5 s11fq3, joined on intercropped's key,
served as reported, never renormalised, PH annual lines only.  Served on
14,127 (2019Q1) and 10,057 (2024Q1) lines, exactly where intercropped
answers; NA on tree and Farm-level rows.  Declared once in data_info.yml.
Plot sums are not 100: 3,062 of 7,986 answered 2019Q1 plots exceed 102, all
intercropped (median 200); 1,270 of 5,847 in 2024Q1.

### #2187 -- Niger plot_features (530a26f76, 299fed7bc, 32dbef641, 30e7aa42a, 81a9bb5ec, 23ed12bbf, 7080b7167, 0782580e1, 64940e869, 78a5a4b17)
ECVMA 2011-12 and 2014-15 from Section 1, passage 1, one row per parcel,
plot_id {field}_{parcel}, under Niger's EHCVM area rule.  999999 is a
tier-B missing code (four decisions); a GPS 0 on a parcel flagged measured
is no reading; MeasuredArea (GPS alone) and GPSMeasured are served; AreaUnit
says square metres.  Was the declared empty frame.
Second-round rulings (2026-12-21):
- 999,998: a fifth tier-B decision decodes the one 2014-15 AS01Q07 of
  999,998 m^2 (flagged measured; estimate 80,000 m^2).  Evidence is the
  data's: the field maximum below 999,999, and the releases' "...98" = "ne
  sait pas" codes.  The triage's "enumerator manual p. 71" does not hold.
  Served: that parcel's Area 99.9998 -> 8.0 ha (its estimate).
- Section 1 attributes: Tenure, PlotCertificate, TenureSystem, SoilType and
  Irrigated from each wave's own codes, one code map per question per wave;
  a code outside a map raises.  The 2011-12 French release's labels swap
  tenure codes 2 and 4; the questionnaires, the English labels and the
  rent/pledge skip say 2 is rent, and that is what is mapped.
- EHCVM GPSMeasured / MeasuredArea: s16aq45 and s16aq47 (on a parcel flagged
  measured, under Area's clamp).  MeasuredArea equals Area wherever served;
  EHCVM rows otherwise equal to base.
Third-round rulings (2026-12-22):
- 999 m^2 in 2014-15 AS01Q07 is decoded, tier B (7080b7167): it spikes.  39
  of 5,634 parcels, the field's third most frequent value after 0 and
  999,999, with none at 998, 1,000 or 1,001 and four other values in
  990-1,010, once each.  No label or questionnaire names it; the evidence is
  the distribution.  38 of the 39 are flagged unmeasured (the rule never read
  them); all 39 are in three grappes.  The one flagged measured goes from a
  0.0999 ha reading to its 1.5 ha estimate, MeasuredArea NA.  The decode is
  on that field only: no estimate field and not 2011-12's GPS field holds 999.
- PlotCertificate: "autre document" is NA, as EHCVM's "Autre" (0782580e1):
  93 parcels (2011-12) and 58 (2014-15) leave True.
- Irrigated matched to EHCVM (64940e869): "non concerné" is False, a
  "manquant" NA, and an "autre" source True where the wave's routing shows it
  is an irrigation source.  Checked first: 2011-12's contre-saison "autre"
  (as01q34a 5, 18 parcels) answers the irrigation-method, irrigation-count
  and sufficiency questions as every named source does, so it is True.
  2011-12's rainy-season "autre" has no follow-up question (31 parcels stay
  NA).  2014-15's is mixed: as a main source (2 parcels) it skips the
  irrigation-method and count questions as rain does, but answers "enough
  water for irrigation?" (AS01Q34: 2 of 2, both yes), which rain is never
  asked (0 of 5,222); as a second source (2 parcels) it skips the method
  question.  The questionnaire prints these skips (pp. 7-8): Q1.31
  "6=Autre ►1.34", rain "►1.35", non concerné "►1.38"; Q1.36 "5=Autre
  ►1.38".  EHCVM serves its own "Wetland" as False.  By ruling (below) they
  stay NA unless another answer is a source (3 parcels).
- SoilFertility stays required (78a5a4b17).  Neither ECVMA questionnaire asks
  soil quality, so every read that includes an ECVMA wave warns once
  (NullReadWarning, SoilFertility), and an ECVMA-only read under
  LSMS_READ_STRICT=1 raises NullReadError: a known, documented failure
  (re-measured at 78a5a4b17 in a private root, after that step's cold
  build).  Recorded in Niger/_/CONTENTS.org.  A follow-up issue for a
  per-wave "not asked" record is drafted, for the maintainer's approval.
Served now (cold, private root, 78a5a4b17):

|                                   | 2011-12               | 2014-15               |
|-----------------------------------|-----------------------|-----------------------|
| parcels                           | 6,664                 | 5,634                 |
| Area from GPS / estimate / NA     | 3,142 / 3,448 / 74    | 3,706 / 1,820 / 108   |
| PlotCertificate True / False / NA | 364 / 4,913 / 1,387   | 240 / 4,578 / 816     |
| Irrigated True / False / NA       | 599 / 6,034 / 31      | 379 / 5,250 / 5       |

Round 3 against round 2 (81a9bb5ec), plot_features: exactly 1 Area, 1
MeasuredArea, 151 PlotCertificate (93 + 58) and 95 Irrigated (24 + 71)
cells move; the EHCVM rows are equal; index and columns unchanged.
farm_size 2014-15 total 13,697.70 -> 13,699.10 ha (households and median
unchanged); yield_kg rows and medians per wave unchanged.  Tenure /
TenureSystem / SoilType counts are in Niger/_/CONTENTS.org.
Against development 05f3ea86f (cold, the lane alone): every other Niger
table is frame-equal; plot_features adds the ECVMA rows and two columns,
and its EHCVM rows equal development's on development's columns.  (Base
8034b77db -> development moves household_roster, household_characteristics
and plot_labor: development's own changes.)

### Cost
Hash stash-probe over the whole corpus (559 _table_cache_hash, 2,345
Wave._input_hash, 45 build_transforms_fingerprint, 38
framework_imports_fingerprint):
- development 05f3ea86f -> 78a5a4b17 (the lane): 50 / 350 / 0 / 0, Niger 25 +
  Nigeria 25 tables, Niger 100 + Nigeria 250 waves.
- round-2 head -> 78a5a4b17 (round 3 alone): 25 / 100 / 0 / 0, Niger only.
- Positive controls: a no-op in df_data_grabber moved 559 / 2,315 / 45 / 11
  (round 1); a no-op in niger.plot_features_for_ecvma moves 25 / 100 / 0 / 0
  (round 3).
Commits after 78a5a4b17: four development merges, ledger edits, Niger and
Nigeria CONTENTS edits (not a build input), three tests and, after the
review, a docstring in niger.py (F5).
On the merged tree, development 568143654 -> merge 2674e2434: the same
50 / 350 / 0 / 0, Niger and Nigeria only (positive control on the merge:
25 / 100 / 0 / 0, Niger).  Not re-probed on the later merge of
development e4b80dc3b (a97ea944e).
On the head 103dba46c (after the merge of eae55b123): development eae55b123
-> head moves 50 / 350 / 0 / 0 of 563 / 2,365 / 47 / 38, Niger 25 + 100 and
Nigeria 25 + 250, nothing else; positive control (a no-op in
niger.plot_features_for_ecvma): 25 / 100 / 0 / 0, Niger.  The F5 docstring
edit in niger.py moves no hash that development does not already see moved.

### Tests
New: test_gh2188_nigeria_w5_work_flags.py, test_gh2179_nigeria_percent_planted.py,
test_gh2187_niger_ecvma_plot_features.py.  Changed: test_gh1944,
test_gh1831_niger_mixed_ecvma_guard, test_gh1831_niger_plot_leaf_enrollment,
test_gh1983_review_fixes (the shipped-decision count).
New after review: test_soil_fertility_stays_required (F1) and two
synthetic crop_production_for_wave tests for percent_planted (F3).
Mutants: 51 of 51 killed (14 first round, 17 second, 17 third, 3 from the
review: SoilFertility optional; the builder dropping percent_planted; 100 on
Farm-level rows; the last three killed on an empty root, without the warm
pins).
On the merged tree 2674e2434 (development 568143654; node, private roots,
BLAS pinned, --dist=loadfile):
- The lane's 13 files on a root where Niger plot_features and Nigeria
  people_last7days / crop_production were cold-built at the merge, so the
  warm-gated served-count pins run: 329 passed, 0 skipped, 0 failed.
- Niger plot_features under LSMS_BUILD_BACKEND=make in a fresh root equals
  the default build (24,711 rows), with development's GH #2079 script-wave
  stamp in force.
- The widened list (556 files naming Niger / Nigeria or a touched table or
  module), empty root: 17,765 passed, 5 failed, 4 errors, 2,964 skipped,
  8 xfailed.  The node's shared /local disk filled during the run; every
  failure and error but one shows ENOSPC, "database or disk is full" or a
  subprocess timeout.  Those eight files rerun on the merge once space
  returned: 499 passed, 1 failed, 2,738 skipped; by test id, each of the 33
  ids that failed or errored in either wide run passed, except the one
  (test_table_structure TestCachePopulation, "at least one country has
  cached data"), which needs a warm root and fails identically at
  development 568143654.
- At 52035832f (ledger and CONTENTS text only over 2674e2434), the nine
  files that read a CONTENTS.org or pin the curated count: 513 passed,
  3 skipped (the two warm-gated served tests and an opt-in import check).
- On the merge a97ea944e (development e4b80dc3b; #2244, #2235, #2237,
  #2245, #2243), warm, private root, targeted:
  - the lane's 34 files: 1,285 passed, 2 skipped (a Feature test that
    needs three countries' caches warm), 0 failed;
  - the merged-in tests touching Niger or Nigeria (#2237's sale screen with
    Nigeria's pinned counts, #2184's served flags, #2016's metrology),
    other countries' served parameters deselected: 70 passed;
  - Niger plot_features under LSMS_BUILD_BACKEND=make equals the default
    build (24,711 rows).
  Served frames as before the merge: Niger plot_features 24,711, Nigeria
  people_last7days 129,817, crop_production 66,090.
- At 009611631 (a dated correction in Nigeria CONTENTS.org over a97ea944e),
  the files that open a CONTENTS.org or pin the curated count, with #2184's
  and #2188's tests, served tests deselected: 600 passed, 1 skipped (an
  opt-in import check).
- On the merge 25ad9f3fd (development eae55b123, #2248), warm, private
  root under 10 GB, targeted:
  - the lane's 34 files, which hold #2248's test_missing_codes.py (83
    passed) and the count pin: 1,288 passed, 2 skipped (the same Feature
    test as before), 0 failed;
  - #2248's tests naming Niger or Nigeria (test_gh1529_niger_3e_cycle_area,
    test_gh2060_niger_ecvma_asset_pairs, test_niger_crop_survey_kg,
    test_gh1288_nigeria_nonfood_sources): 90 passed;
  - Niger plot_features under LSMS_BUILD_BACKEND=make equals the default
    build (24,711 rows).
  Served frames unchanged: Niger plot_features 24,711, Nigeria
  people_last7days 129,817, crop_production 66,090.
- At the head 103dba46c (docstring and CONTENTS only over the merge), the
  four touched test files data-free: 170 passed, 5 skipped (warm pins).
- At f8dab5240 (CONTENTS wording and ledger over 103dba46c), the files that
  open a CONTENTS.org or pin the curated count, with #2184's, #2188's and
  #2179's tests, served tests deselected: 612 passed, 1 skipped (an opt-in
  import check).

Count pin: #2248 merged first, so the merge sets
tests/test_gh1983_review_fixes.py's curated-decision count to 162 (#2248's
156 + this PR's 6), recounted on the merge with missing_codes.load_decisions
over every country's missing_codes.yml: 162 (Niger 46, Nigeria 11).  None of
#2248's 22 Niger and 11 Nigeria decisions names a (file, variable) of this
PR's six.

### By ruling: "autre" water sources
The maintainer ruled (2026-12-22) "only where the routing shows it, as
built".  True only where the wave's own routing shows an irrigation source:
2011-12's contre-saison "autre" (18 parcels, 16 of them newly True).  NA for
34 parcels: 31 2011-12 rainy-season "autre" (no follow-up asked) and 3 in
2014-15 (2 main-source "autre", routed to the irrigation-sufficiency
question, yes, but past the method and count questions; 1 rain parcel with
an "autre" second source, routed past everything).  Irrigated 2011-12
599 / 6,034 / 31, 2014-15 379 / 5,250 / 5.

### Review fixes (dispatch f6343218)
- F1: a test that Niger's scheme keeps SoilFertility required (fa1838f13).
- F3: percent_planted through crop_production_for_wave on synthetic frames:
  annual lines as reported, an unmatched line NA, tree and Farm-level rows
  NA (e97a7f92d).
- F2: Nigeria CONTENTS.org: in W5 only the farm pair is skipped (s4aq11
  blank for all 4,133 members with s4aq10 Yes); s4aq8 is answered by every
  member with s4aq6 Yes (51 Yes, 3,252 No) (ee29a9da6).
- F4: Niger CONTENTS.org counts: 92 (not 94) of 4,296 2014-15 plot keys
  without a plot_features row, measured; 67 (not 105) positive readings on
  unmeasured parcels once the 999 m^2 code is decoded (2b4e4918b,
  c09ec9ea1).
- F5: the _ecvma_irrigated docstring and Niger CONTENTS.org cite the
  printed 2014-15 routing and the ruling; served values unchanged
  (103dba46c).
- F6: no change asked; none made.

### Not changed here (residuals)
- country.py's Niger ECVMA absence proof (_owned_mixed_wave_absences's
  Niger branch, _niger_ecvma_plot_features_answer) is dead code on the
  shipped config; country.py is outside this lane.  Left (decision of
  2026-12-22).
- Niger 2018-19 s16aq47: 26 readings flagged measured at or under 1,000 ha
  are over 1,000 times the farmer's estimate, and 22 exceed 100 ha (2021-22:
  1 and 0).  Area has served them since GH #167; MeasuredArea now does too.
  No change here (decision of 2026-12-22); an issue is drafted.
- A per-wave "not asked" record for Site B (the SoilFertility ruling); an
  issue is drafted.
- .coder/coverage/latest.csv still grades the ECVMA cells absent (a
  generated snapshot).

Merge-tree (read-only) of the head 103dba46c against the 51 sweep branches
committed since 2026-12-19: clean except followups-20261219,
review-followups-20261219 and framework-20261220, which conflict with
development eae55b123 itself.  GitHub development has since moved to
b2b59c8f1 (#2261); merge-tree with it is clean.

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

Second round (§11):
- `people_last7days_from_s4aq`'s helper branch -- OK (§11a): the ruling's rule
  (a helper is `s4aq6` No and `s4aq8` Yes); the 377 moved cells are exactly the
  raw helper set.
- Fifth tier-B decision (999998) and `ECVMA_AREA_CODES` -- OK (§3, §11b):
  `load_decisions` accepts it; evidence kinds `issue`, `field-maximum`,
  `documentation` from `EVIDENCE_KINDS`; the builder still raises on either code.
- `plot_features_for_wave`'s `MeasuredArea` / `GPSMeasured` -- OK (§2, §11c):
  reuses the wave's own `gps_flag` / `area_gps` and `Area`'s clamp; served
  equal to `Area` wherever it is served.
- `ECVMA_SECTION_1` and siblings, `_ecvma_codes`, `_ecvma_map`,
  `_ecvma_irrigated` -- OK (§11d): one map per question per wave on the wave's
  own codes (the ruling), targets by meaning from Niger's EHCVM `harmonize_*`
  tables, not those tables themselves (their codes differ). Served values are
  in the canonical vocabulary (`data_info.yml` `Tenure` / `TenureSystem`
  spellings) and, for `Tenure` and `SoilType`, a subset of what the EHCVM
  waves serve; `TenureSystem` `customary` is canonical but not served by
  Niger's EHCVM waves (checked on the cold `81a9bb5ec` frame,
  `scripts-agw-ngne/vocab_chk.py`).

Third round (§12):
- `ECVMA_GPS_CODES` and the sixth tier-B decision (999) -- OK (§3, §12a): the
  ruling's condition (a spike) is met and stated; `load_decisions` accepts the
  entry (evidence kinds `issue`, `mass-point` from `EVIDENCE_KINDS`); the
  builder's guard is scoped to the one field, so an estimate of 999 m^2 stays
  an area.
- `ECVMA_DOCUMENT_CERTIFICATE` code 4 -> NA -- OK (§12b): EHCVM's
  `s16aq13` 6 "Autre" precedent.
- `_ecvma_irrigated` -- OK (§12c): EHCVM's `harmonize_water` serves False for
  every non-irrigation answer (Rain-fed, Wetland); "autre" is True only where
  the wave's own routing shows an irrigation source, which the ruling asked to
  be checked first.

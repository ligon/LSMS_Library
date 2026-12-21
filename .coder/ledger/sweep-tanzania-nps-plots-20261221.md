# Prior-Art Ledger: Tanzania NPS plot tables, both seasons (GH #2097, ruling A2); stage 1 `plot_features`

**Search tier used:** ripgrep and git (the floor). The GitNexus MCP server did
not connect this session, so `rg` call-site sweeps replace `gitnexus_impact`.
Inherits [STANDING](STANDING.md) and the earlier
[GH #2097 acquisition ledger](2097-tanzania-nps-agriculture.md). Paths under
`T/` are relative to `lsms_library/countries/Tanzania/`.

**Status: design step only. Nothing is built.** This ledger records the
rulings, the counted evidence and the questions that stop the build. Every
count below is a NATIVE read of the held release members (`get_data_file` +
`pyreadstat`, no missing-code decoding). The household join is a proxy
through the UPD cover (`upd4_hh_a.dta`, exact `(round, r_hhid)`) and
`_/updated_ids.json`. It is not a join to the served `sample()`; that check
belongs to the build stage.

Base: development `ca9424412`. Compute: Slurm job 43595150 (n0228), private
data roots under `/local/job43595150/data/tznps-*`. Scripts and raw outputs:
`/global/scratch/users/ligon/tmp/sue-compute/scripts-tznps/` and
`.../out/tznps-{meta,hash,fbase,fprobe,tbase,tprobe}/`.

## §1 Task, restated

The maintainer ruled A2 on #2097 (2026-12-21). Serve BOTH seasons from the
original NPS agriculture releases: rounds 1-4, WB catalog 76, 1050, 2252 and
2862, plus the Extended Panel release WB 3455 for round 4. Keep 2014-15
Refresh and Extended distinguishable. Stage one table per PR, `plot_features`
first. Within a table, do rounds 2-4 before round 1. Existing UPD results must
not change silently. Keep missing or unasked items distinct from zero. The
hired-labour gate (A1, ruled (c)) and #2116 bind the later `plot_labor` stage,
not this one.

Follow-up rulings, 2026-12-21, relayed by the coordinator:

1. **Season is an index level.** Each plot (or plot-crop) gets one row per
   season, with a `season` index level whose values are long rains and short
   rains. The 2019-20 and 2020-21 waves get the level too. Register it for
   `Feature()` in `data_info.yml`'s `index_info`. Reuse an existing canonical
   name and values if one exists. If adding the level to a registered index
   would move other countries' frames, or how `Feature()` assembles them,
   measure it and stop before building.
2. **`plot_features` first.**

In the library's terms: Tanzania `plot_features` is a script-path table
(`materialize: make`) whose country index is `(t, i, plot_id)`. Today it is
built for the two modern waves only. `2008-15/` (one folder, four logical
waves via `wave_folder_map`) serves nothing for it. This stage adds the four
logical waves, adds a `season` level for all six waves, and registers the
level canonically.

## §2 Existing machinery (this task's area)

| symbol | path | what it does | tested? | decision |
|---|---|---|---|---|
| `plot_features_for_wave` | `T/_/tanzania.py` | modern AG_SEC_02 + 3A merge: GPS-else-estimate area clamped to (0, 2500] acres, Tenure/TenureSystem/Soil/Irrigated/Owned/Certificate/ErosionProtection/Fallow | `tests/test_gh1831_tanzania_plot_features_publication.py` | reuse its column rules for R4 and Extended, whose 3A instrument matches; new module for R1-R3 mappings (`tanzania.py` is digest-pinned by the #905 oracle) |
| `_/plot_features.py` | `T/_/plot_features.py` | concatenates `WAVES = ['2019-20','2020-21']`, `id_walk`, writes `var/plot_features.parquet` | same | extend |
| `Independent Wave Leaves: plot_features` | `T/_/data_scheme.yml:45-50`; `Country._owned_tanzania_upd_absences`, `lsms_library/country.py:7891` | certifies that 2008-15 has NO producer; it refuses the certificate when `2008-15/_/plot_features.py` exists or the table is in `Logical Table Waves` | `tests/test_gh1831_tanzania_plot_mixed_upd_publication.py` | must be retired for this table (build route, §6 D6) |
| `Logical Table Waves` | `T/_/data_scheme.yml:4-6`; `country.py:3617`, `3823` | lets a `2008-15/_/` script produce named logical waves | `plot_geovariables` tests | reuse (precedent: `plot_geovariables`) |
| `bridge_native`, `_cover_keys`, `GeoSource` | `T/_/tanzania_geovariables.py` | exact `(round, r_hhid)` membership in the UPD cover, `updated_ids` ambiguity check, review reasons, `SourceMember` provenance column, pinned-checksum reads | `tests/test_gh449_tanzania_geovariables.py` | reuse for keys and provenance |
| `WaveSources.read` | `lsms_library/source_access.py` | reads an exact member with a pinned checksum | `tests/test_source_access.py` | reuse |
| `source`, `_plot_roster`, `crop_areas` | `examples/tanzania_nps_agriculture.py`, `examples/tanzania_nps/{members,seasons}.tsv` | #2127's native readers: per-round field positions, 2A/2B area fields, the Extended view `ll.Wave('2014-15', '2014-15-EXT', country)` without registering a wave | `tests/test_gh2097_tanzania_nps_agriculture.py` | reuse the member manifest and field positions; the example module is not package code, so copy no import from `examples/` |
| `_align_to_canonical_levels`, `_select_kept_shape` | `lsms_library/feature.py:495`, `:626` | fabricate a declared sentinel level; keep the canonical shape | `tests/test_feature_canonical_index.py` | reuse unchanged |
| `farm_size`, `nb_plots`, `yield_kg`, `fertilizer_rate` | `lsms_library/transformations.py:8549`, `:8588`, `:7028`, `:9349` | sum `Area` per `(t, i)` or per land key, or count rows, over `plot_features` | `tests/test_863_transforms.py`, `tests/test_plot_id_canonical.py` | consumers that assume one row per plot (§6 Q3) |
| WB `TZA_NPS{1,2,3,4,4_refresh}.do` | `/global/scratch/fsa/fc_jevons/ligon/reference/lsms-isa-harmonised/Reproduction_v2/Code/Cleaning_code/` | long-rains plot block only: `plot_owned` R1 `s3aq22 in {1,5}`, R2 `ag3a_24`, R3 `ag3a_25 in {1,5}`; `plot_certificate` R1 `s3aq25`, R2 `ag3a_27`, R3 `ag3a_28 not in {9,10,11}`; MI-imputed GPS area | n/a | prior art for Q5; the library does not impute |

## §3 Definitions and conventions in force

- `season` is already a canonical index level of `crop_production`,
  `plot_labor` and `plot_inputs` (`lsms_library/data_info.yml` index_info,
  around line 95), with sentinel `unknown_season` in `missing_level_sentinels`
  (around line 384). Its values are DELIBERATELY not harmonized: Uganda serves
  `A`/`B`, GhanaSPS `major`/`minor`/`annual` (`data_info.yml`, `Columns:
  crop_production: season`, around line 1595: "DELIBERATELY NO `spellings:`
  BLOCK"). No country serves a long/short-rains season. Malawi (dry-season
  production unserved) has no season level; Nigeria and Ethiopia PP/PH are
  visits encoded as distinct `t`, not seasons (`.claude/skills/add-feature/pp-ph/SKILL.md`).
- `plot_features` is registered `(t, v, i, plot_id)` with no sentinels. All
  23 countries that build it declare `(t, i, plot_id)`. The canonical block's
  comment says per-season detail "belongs in a future plot_cultivation table"
  (`data_info.yml`, `plot_features:`). The ruling supersedes that comment for
  Tanzania.
- `Area` is hectares, `required` (`data_info.yml`, `plot_features: Area`).
  `Tenure` and `TenureSystem` are closed `spellings` vocabularies
  (`owned`, `use_right`, `rented_in`, `sharecropped_in`, ...;
  `granted_right_of_occupancy`, `customary`, ...).
- An unregistered derivation is a defect (`CLAUDE.md`, "Derived Values").

## §4 Invariants and idiosyncrasies (named)

Read: all of `T/_/CONTENTS.org` headings, with the sections on #2097,
survey design, sub-panels, #449, #1831, WB 3455, #2003; the skills
`multi-round-waves.md`, `tanzania-panel-design.md`, `add-feature/SKILL.md`
and `add-feature/pp-ph/SKILL.md`; issues #2097, #449, #1514, #2105-#2121.

1. **`2008-15/` is one folder, four logical waves** (`wave_folder_map`). A
   2008-15 script must emit distinct `t` per round. Original-release members
   sit in `Data/NPS-R1..R4/`; WB 3455 (Extended) sits in the unregistered
   `2014-15-EXT/` folder, which must not become a seventh wave (it would
   count 989 households twice in 2014-15; `CONTENTS.org`, WB 3455 entry).
2. **NPS back-casting of `i`.** Each round's native key (`hhid`, `y2_hhid`,
   `y3_hhid`, `y4_hhid`) equals the UPD `r_hhid` for that round. The framework
   then walks it with `updated_ids`. A household can sit on several UPHI
   lines: compare membership on one exact `(round, r_hhid)`, never fan rows
   out over tracking lines ([2097 ledger](2097-tanzania-nps-agriculture.md) §4).
3. **Refresh vs Extended (2014-15).** WB 2862 holds Refresh only (3,352
   households, `ha_07_1 == NO` in the cover); WB 3455 holds the 989 Extended
   households. The plot households are disjoint: Refresh 2,090, Extended 622,
   overlap 0. Filenames overlap; directory and release identify the sample.
4. **Long/short-rains reference seasons.** Section 2A/3A/4A are the long rains
   (masika), 2B/3B/4B the short rains (vuli). The labels reuse long-season
   wording inside 3B (R2 `ag3b_38` "long rainy season 2010"; R3/R4 `ag3b_40`
   "long rainy season 2012/2014") and #2107 records wrong years in R4
   `ag3b_76`. Read section, not label.
5. **The y3 key corrections.** Two R3 keys are the old sides of corrections
   (UPD guide p. 14). In the plot files exactly 1 R3 household (1 plot) is
   outside the round-3 cover; the #449 bridge holds such rows for review as
   `unmatched_cover_key` and does not guess.
6. **3B asks lasting attributes only of NEW plots (R1-R4, Extended).** For a
   plot already listed in 3A (`s3bq1b` / `ag3b_1b` / `ag3b_01b` = 1), 3B
   records use status, soil, irrigation, erosion, ownership and title ZERO
   times in every round. It asks only "Did the household cultivate this plot
   in the short rainy season?" (`s3bq36` / `ag3b_38` / `ag3b_40`) and the
   short-season input and labour blocks. The modern 3B (2019-20, 2020-21)
   re-asks everything for each short-season plot. New in this ledger; to be
   added to `CONTENTS.org` at build.
7. **`ag3a_25` changes meaning between R3 and R4.** R3 (and R1 `s3aq22`,
   R2 `ag3a_24`) asks OWNERSHIP STATUS (owned / used free of charge / rented
   in / shared-rent / shared-own); R4, Extended and the modern rounds ask HOW
   ACQUIRED (11 codes). The title questions change too (below, Q5).
8. **Pinned bytes.** `tanzania.py` is digest-pinned by the #905 oracle
   (`tests/tanzania_crop_marker_oracle.py`); the modern `plot_features.py`
   leaf scripts and the `Makefile` are digest-pinned in
   `Independent Wave Leaves`. Any modern-wave change re-pins them; new logic
   goes in a new module.
9. Coordinates (`ag2a_06_*`, `ag2b_17_*`) are never emitted. R4's EA offset
   file has no household or plot key (#2121) and is not used.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| household key `i` | reuse `bridge_native` semantics (exact cover membership, review rows) + framework `id_walk` | §4.2, §4.5 |
| reading members | reuse `WaveSources.read` with the #2127 member checksums | provenance pinned per release |
| R4 / Extended / modern columns | reuse `plot_features_for_wave` rules | same instrument from R4 on |
| R1-R3 Tenure, Owned, Certificate, TenureSystem | new mapping, to be ruled (Q5) | different questions |
| season level | reuse the canonical name `season` and sentinel `unknown_season` | §3 |
| provenance and Refresh/Extended | reuse the `SourceMember` column (`plot_geovariables`) | §6 D3 |

## §6 Design

### Recorded rulings

- A2 (2026-12-21) and the two follow-ups, quoted in §1.

### Counted evidence

Complete keys (household and plot both present). R3, R4 and Extended files
carry lines with no plot key (R3 2A 1,710, 2B 4,986; Refresh 2A 1,262, 2B 3,337;
Extended 2A 367, 2B 984),
counted separately as #2097 asks.

| sample | 2A plots | 2B plots | 3A | 3B | 3B continuing (listed in 3A) | 3B new | continuing cultivated in short rains (yes / no) | 2A households |
|---|---|---|---|---|---|---|---|---|
| R1 2008-09 | 5,128 | 86 | 5,126 | 5,182 | 5,096 (+1 gate blank) | 85 | 1,318 / 3,777 | 2,284 |
| R2 2010-11 | 6,038 | 38 | 6,038 | 6,076 | 6,025 (+19 blank) | 32 | 1,369 / 4,656 | 2,630 |
| R3 2012-13 | 7,447 | 27 | 7,447 | 7,474 | 7,443 (+5 blank) | 26 | 1,664 / 5,777 | 3,300 |
| R4 Refresh | 4,275 | 16 | 4,275 | 4,291 | 4,275 | 16 | 1,592 / 2,683 | 2,090 |
| R4 Extended | 1,359 | 6 | 1,359 | 1,365 | 1,359 | 6 | 460 / 899 | 622 |

- Keys are unique in every member (0 duplicates); 2A and 2B never share a
  plot. Off-roster (#2113): R1 has 1 3B plot outside 2A union 2B, 33 roster
  plots without a 3B row, and 2 2A plots without 3A; R2-R4 and Extended none.
- Lasting attributes on 3B NEW plots (use / soil / ownership / title):
  R1 85 / 84 / 85 / 21; R2 31 / 25 / 31 / 6; R3 26 / 21 / 26 / 5;
  R4 16 / 16 / 16 / 2; Extended 6 / 6 / 6 / 2. On continuing plots: 0.
- Section 4B (short-season crops) covers 1,216 / 1,125 / 1,273 / 755 / 206
  plots, of which 1,133 / 1,098 / 1,255 / 739 / 200 are 2A plots (15-22% of
  2A).
- Household bridge: every plot household is in its round's cover except R3
  (1 household, 1 plot). Ambiguous canonical households under `updated_ids`:
  0 in every round. Households renamed by `updated_ids`: R2 2,196, R3 2,500,
  Extended 435, Refresh 0.
- Area. 2A measures each long-rains plot once; 2B measures only the new
  short-rains plots. GPS gate (R2+), 2A yes / no / blank, and gated-yes with
  no GPS: R2 4,723 / 1,315 / 0, 0; R3 5,398 / 2,046 / 3, 2; Refresh
  2,920 / 1,352 / 3, 1; Extended 894 / 465 / 0, 1. R1 has no gate; GPS for
  856 of 5,128. GPS exactly zero: R1 1, R2 4, R3 14, Refresh 20, Extended 4
  (modern 6 and 17; 2020-21 also has 5 GPS values above 2,500 acres).
  Farmer estimate zero: 2, 9, 3, 6, 3.
- Modern waves. 2019-20 (one roster, AG_SEC_02): 2,305 plots, 2,030 answered
  in 3A, 215 answered in 3B (all also in 3A). The short-season gate
  `ag2a_05a` says yes for 389: 192 of them answered 3B, 197 did not, and 23
  plots answered 3B with the gate at no. 2020-21: 6,560 plots, 5,603 answered
  in 3A, 845 in 3B, and `ag3b_00` = yes for exactly those 845. Where both
  seasons answer, the short row is information, not a copy: use status
  differs on 89 of 215 and 347 of 845 plots, how-acquired on 3 and 38, title
  (28a) on 1 of 160 and 24 of 632, and soil is answered only in 3B on 86 and
  333 plots.

### Measured: registering the level (follow-up ruling 1)

Probe patch (`scripts-tznps/probe_season_registration.patch`, data_info.yml
only): `plot_features: (t, v, i, plot_id, season)` and a
`missing_level_sentinels: plot_features: season: unknown_season` entry.
Base and probe cold in separate private roots.

- Hashes (`hashprobe.py`/`hashcmp.py`): 0 of 559 table, 0 of 2,345 wave,
  0 of 45 `build_transforms_fingerprint`, 0 of 38
  `framework_imports_fingerprint` moved. `data_info.yml` is not a build
  input. Positive control (the same patch plus one comment line appended to
  `T/_/plot_features.py`, `scripts-tznps/probe_poscontrol.patch`): 27 of 559
  table and 162 of 2,345 wave hashes moved, all Tanzania; 0 fingerprints.
  So the probe sees a Tanzania build input, and the 0 for the registration
  stands.
- `Country(c).plot_features()`: frame-equal, base vs probe, for all 23
  countries.
- `Feature('plot_features')()`: all 23 countries kept, 579,455 rows both
  sides. The probe frame gains a `season` level holding `unknown_season` on
  every row (Tanzania included, as no country yet serves a season); with
  that level dropped it is `assert_frame_equal` to base (same columns, same
  dtypes).
- What does move: every call now emits one aggregated `UserWarning`
  ("aligned country frames to the canonical index ... added constant
  sentinel level(s)") and carries `attrs['canonical_alignment']` naming all
  23 countries. Three warnings appear only in base (two categorical-mapping
  `RuntimeWarning`s and a `UnicodeWarning`). Base built 9 countries cold
  inside `Feature`, the probe built them before it, so these are most
  likely build-time warnings rather than an effect of the patch (inferred,
  not isolated).
- Without the sentinel (from code, `feature._select_kept_shape`): once
  Tanzania alone carries `season`, the canonical shape wins and the other 22
  countries are EXCLUDED with a divergent-shape warning. Without the
  registration, Tanzania's extra level is the divergent one. So the sentinel
  is required, not optional.
- Targeted tests under the probe: 1,025 passed, 11 skipped, as on base
  (below).

### Questions that stop the build

**Q1. Registration (the follow-up asked me to stop here).** Measured above:
no hash and no Country frame moves; `Feature` keeps every country and every
row, adds a constant `season = unknown_season` level to the 22 other
countries, and adds one warning and one attr to every call; the 15 targeted
test files pass unchanged (1,025 tests). Proposed default:
register `(t, v, i, plot_id, season)` with sentinel `unknown_season`. The
warning is the existing Contract-B report and fires on every call; say if you
want it to stay that loud for `plot_features`.

**Q2. Which plots get a short-rains row?** The ruling reads "each plot gets
one row per season". In R1-R4 that reading gives every 2A plot a short-rains
row although 3B recorded nothing about it except whether it was cultivated.

| option | R1 | R2 | R3 | R4 Refresh | Extended | 2019-20 | 2020-21 |
|---|---|---|---|---|---|---|---|
| (a) every plot in either roster (face value) | 5,215 rows / 2,297 hh | 6,076 / 2,635 | 7,474 / 3,311 | 4,291 / 2,092 | 1,365 / 623 | 2,305 | 6,560 |
| (b) cultivated in short rains, plus new 2B/3B plots | 1,407 / 797 | 1,408 / 770 | 1,692 / 957 | 1,608 / 960 | 466 / 274 | 389 gate or 215 answered | 845 / 581 |
| (c) only plots 3B describes (new plots; modern answered) | 89 / 66 | 41 / 33 | 27 / 24 | 16 / 15 | 6 / 5 | 215 / 156 | 845 / 581 |

Under (a), 3,777 R1 short rows record only "not cultivated" (R2 4,656, R3
5,777, Refresh 2,683, Extended 899).
(a) and (b) need a column for the short-season cultivation answer, which no
canonical `plot_features` column holds. In 2019-20 the roster gate (389)
and the answered 3B rows (215) disagree in both directions. No default is
proposed; this decides the row count of every later plot table too.

**Q3. What does a short-rains row carry?**
(i) Area. Each plot is measured once: in 2A for long-rains plots, in 2B for
new short-rains plots. `farm_size` and `yield_kg` sum `Area` over rows, and
`nb_plots` counts rows. Repeating Area on both season rows doubles Tanzania's
`farm_size` for every household with a short-season plot (2020-21: 581
households, 845 plots) and changes `yield_kg` and `fertilizer_rate`, unless
those transforms learn about `season` (a `transformations.py` change).
Proposed default: Area and SelfReportedArea on the row of the roster that
measured the plot, NA (not asked) on a continuing plot's short row. Then
`farm_size` and `yield_kg` are unchanged, but `nb_plots` counts plot-seasons
in every Tanzania wave (2020-21: 845 more rows).
(ii) Lasting attributes. R1-R4 3B never asks them of continuing plots.
Proposed default: NA, never copied from 3A (copying would be an unregistered
construction). Modern 3B answers are served as recorded per season.

**Q4. GPS area fill (#2117).** The modern rule, already served for 2019-20
and 2020-21 and unregistered as a derivation, is Area = GPS if in
(0, 2,500] acres, else the farmer estimate. #2117 says a measured-yes plot
with no GPS value cannot take the farmer answer "without a separate policy".
Counts: gated yes with no GPS 0 / 2 / 1 / 1 (R2 / R3 / Refresh / Extended,
0 modern); GPS zero 1 / 4 / 14 / 20 / 4 (R1-Extended), 6 / 17 modern;
GPS above 2,500 acres 5 (2020-21). R1 has no gate. Options: (a) one rule in
all six waves, the modern one, registered as a derivation with a per-row
`Derivation` key where Area is the farmer estimate; (b) NA Area where the
gate says measured and GPS is missing or zero, which would change served
2019-20 / 2020-21 rows (6 and 17 zero-GPS plots). Default: (a).

**Q5. R1-R3 ownership and title.** R1-R3 ask ownership status; R4 on asks how
acquired (§4.7). Title: R1 `s3aq25` yes/no + `s3aq26` type; R2 `ag3a_27`
yes/no + `ag3a_28` type 1-10; R3 `ag3a_28` type with 11 = NO TITLE and no
yes/no; R4 on `ag3a_28a` (GRO / CCRO / none) + `ag3a_28d` (8 other
documents). Proposed mapping for R1-R3, following WB prior art:
`Tenure` 1 owned, 2 use_right, 3 rented_in, 4 sharecropped_in, 5 part_owned;
`Owned` = status in {1, 5}; `Certificate` = title yes (R1, R2) or type not
11 (R3; WB also treats 9-10 as no title); `TenureSystem` from type 1 →
granted_right_of_occupancy, 2 → customary, else NA. The R4 rule sets
`Tenure = rented_out` when the plot was rented or given out (`ag3a_03` 2 or
3); same rule proposed for R1-R3. Confirm or amend.

### Decisions recorded with precedent (not asked)

- **D1. Season values:** `long rains`, `short rains`, as ruled. Name
  `season`, reusing the canonical level. NPS uses "long rainy season" also
  for the single season of unimodal regions; served as the section says.
- **D2. `t` mapping:** R1 → 2008-09, R2 → 2010-11, R3 → 2012-13, R4 Refresh
  and Extended → 2014-15, emitted by `2008-15/_/plot_features.py` under
  `Logical Table Waves` (precedent `plot_geovariables`).
- **D3. Refresh vs Extended:** disjoint `i`; distinguished in the served
  frame by a `SourceMember` column naming the release member (precedent
  `plot_geovariables`). Extended is read through the #2127 source view, not
  a registered wave.
- **D4. Keys:** `i` = the round's native household key, kept only on exact
  cover membership; the 1 R3 non-member is held for review as in #449, not
  guessed; framework `id_walk` after. `plot_id` = native `plotnum` text.
  No plot linkage across rounds is attempted.
- **D5. Coverage:** 2008-15 serves no `plot_features` today and has no UPD
  plot rows, so original-release rows cannot collide with UPD rows. The
  modern waves gain the level and short rows by ruling; their existing
  long-rains rows must be frame-equal after dropping `season`.
- **D6. Build route:** retire `plot_features` from `Independent Wave Leaves`
  and add it to `Logical Table Waves` with a `2008-15/_/plot_features.py`
  (config plus scripts), if measurement shows that route publishes. If it
  needs `country.py` (`_owned_tanzania_upd_absences`), raise it with the
  coordinator first.
- **D7.** Rounds 2-4 before round 1, per the ruling; R1 lacks a GPS gate
  and has one off-roster plot.

### Measurements: tests under the probe

`scripts-tznps/reg_tests.sh`, cold private roots, `-n 1 --dist=loadfile`,
BLAS pinned, 15 files: `test_feature_canonical_index`, `test_plot_id_canonical`,
`test_schema_consistency`, `test_feature_vocabulary`, `test_863_transforms`,
`test_gh1460_yield_area_t`, `test_gh1475_country_crop_transforms`,
`test_gh1287_tanzania_concatenator_refusal`,
`test_gh1831_tanzania_plot_features_publication`,
`test_feature_attrs_carriers`, `test_gh1906_feature_audit_harness`,
`test_null_index_guard`, `test_gh2097_tanzania_nps_agriculture`,
`test_feature_required_index`, `test_no_v_join_declarative`.
Base and probe both: 1,025 passed, 11 skipped (identical skip list: warm-cache
gates in `test_feature_canonical_index` and `test_863_transforms`), 0 failed.
No test pins `plot_features`' canonical index or its sentinel set, so the
registration needs its own test at build (and one mutant).

### Findings bearing on later tables (#2106-#2121)

#2106, #2115, #2116 (labour); #2111, #2118 (inputs); #2119 (perennial
years); #2112 is Nigeria; #2108 Uganda. For `plot_features`: #2113 (keys,
counted above), #2117 (area, Q4), #2120 (fallow years; `Fallow` reads use
status only), #2121 (EA offsets, unused), #2107 (season wording), #2105
(weights; not used here).

---
### Phase 3: verification

Not reached; nothing built.

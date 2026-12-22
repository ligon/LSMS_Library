# Prior-Art Ledger: Tanzania NPS plot tables, both seasons (GH #2097, ruling A2); stage 1 `plot_features`

**Search tier used:** ripgrep and git (the floor). The GitNexus MCP server did
not connect this session, so `rg` call-site sweeps replace `gitnexus_impact`.
Inherits [STANDING](STANDING.md) and the earlier
[GH #2097 acquisition ledger](2097-tanzania-nps-agriculture.md). Paths under
`T/` are relative to `lsms_library/countries/Tanzania/`.

**Status: built.** The design step stopped on Q1-Q7; the maintainer ruled
them on 2026-12-21 (below, "Rulings on Q1-Q7"). The build is `05af0febd`
(base `4342a8ebd`, development `5b50bfdea` merged as `edc653d84`); Phase 3
holds its measurements, and the drafts for the coordinator follow it. The
design sections are kept as they were asked. In the design sections every
count is a NATIVE read of the held release members (`get_data_file` +
`pyreadstat`, no missing-code decoding). The household join is a proxy
through the UPD cover (`upd4_hh_a.dta`, exact `(round, r_hhid)`) and
`_/updated_ids.json`. It is not a join to the served `sample()`; Phase 3
makes that check on the build.

Design base: development `ca9424412`. Compute: Slurm job 43595150 (n0228), private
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

Read in full: the `T/_/CONTENTS.org` sections on #2097 (field
interpretation, season wording, R4 acreage), survey design, sub-panels,
#449, #1831, WB 3455 and #2003, and the headings of the rest; issue #2097
with its comments. Searched for `season` only: the skills
`add-feature/SKILL.md` and `add-feature/pp-ph/SKILL.md`. Skimmed:
`multi-round-waves.md` and `tanzania-panel-design.md`. Triaged by title and
opening lines only, not read in full: #1514 and #2105-#2121.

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
   (UPD guide p. 14). In the plot files exactly 1 R3 household (1 plot, in
   2A) is outside the round-3 cover, and it IS one of those two old sides:
   it is in the original `HH_SEC_A`, not in the UPD round-3 cover and in no
   other UPD round (`scripts-tznps/counts7_r3key.py`). The #449 bridge holds
   such rows for review as `unmatched_cover_key` and does not guess (Q6).
6. **3B asks lasting attributes only of NEW plots (R1-R4, Extended).** For a
   plot already listed in 3A (`s3bq1b` / `ag3b_1b` / `ag3b_01b` = 1), 3B
   records use status, soil, irrigation, erosion, ownership and title ZERO
   times in every round. It asks whether the household cultivated the plot in
   the short rains (`s3bq36` / `ag3b_38` / `ag3b_40`) and the short-season
   input and labour blocks. R1 and R3 3B also carry a short-season "how did
   you acquire this plot" question, answered almost only for new plots:
   R1 `s3bq67` 77 new, 2 continuing; R3 `ag3b_78` 18 new, 1 continuing (and
   the season-year questions R1 `s3bq65` 81 / 3, R3 `ag3b_76` 24 / 1). The
   modern 3B (2019-20, 2020-21) re-asks everything for each short-season
   plot. Recorded in `CONTENTS.org` by this branch.
   "New" has two witnesses that disagree on a few plots: roster membership
   (2B) and the 3B listed-in-3A answer. R1: 2 2B plots answer "listed", 2 2A
   plots answer "not listed", 1 2A plot is blank, 1 plot is in neither
   roster. R2: 3 2B plots answer "listed", 3 2A plots "not listed", 13 2A
   and 6 2B blank. R3: 4 2A and 1 2B blank. R4 and Extended agree. Proposed:
   the roster defines "new", because the roster is where the plot's area was
   measured; the 3B answer is not used to move a plot between rosters.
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

#### Rulings on Q1-Q7 (maintainer, 2026-12-21, relayed by the coordinator)

- **Q1.** Approve the canonical `season` sentinel route (`unknown_season`), as
  measured.
- **Q2.** Short-rains rows for CULTIVATED plus NEW plots: R1 gives 1,407.
  Plots answered "not cultivated" get no short-rains row. For 2019-20, use the
  roster's cultivated plots (389). State how the 3B attribute answers (215)
  attach.
- **Q3.** Area appears once, on the row of the roster that measured the plot.
  Lasting attributes are NA on the short row, not copied from 3A.
- **Q4.** Register #2117's GPS-else-farmer-estimate as a derivation: a
  `Derivation` key on the rows that use the estimate. Values are unchanged.
- **Q5.** Follow the World Bank's harmonized ownership code. For a new
  short-rains plot, use the ownership question.
- **Q6.** This overrides the proposal (hold for review). Record the
  old-to-new pairing for the R3 key from the panel guide (p. 14), and serve
  the plot. Cite the guide. If the pairing cannot be established from the
  guide or the data, stop and report; do not guess.
- **Q7.** Season values are `long rains` / `short rains`.

#### Rulings on the four review questions (maintainer, 2026-12-21, relayed by the coordinator)

These answer the four "Questions for review" of the stage-1 PR body and are
implemented in `b2ef6f40e` (1-3) and `9779cb440` (4).

1. **Short-rains gate: union, with the source named.** In 2019-20 and
   2020-21 a plot gets a short-rains row when EITHER the roster's
   `ag2a_05a` OR the module's gate (`ag3b_00`) says yes. `SourceMember`
   names which instrument(s) said yes. Count the disagreements per wave.
   Supersedes the modern-wave part of Q2.
2. **Keep the 14 new plots answered "not cultivated"** (R1 3, R2 6, R3 5),
   as built: the ruling's "cultivated + new plots" includes them.
3. **Acquisition code 11 is NA in every round**, following the WB code.
   The 2019-20 and 2020-21 rows move from "not owned" to NA.
4. **Fix the #1831 protection in this PR**, for this script-path table; stop
   if the change moves hashes outside Tanzania.

Reading of Q2 against the counts. The ruled R1 figure of 1,407 is option (b)
of the table under Q2: cultivated in the short rains, UNION every new plot
(2B roster, or 3B "not listed in 3A"). That union includes the new plots
whose own 3B answer is "not cultivated": 14 (R1 3, R2 6, R3 5; none in
round 4), every one of them on the 2B roster, which measured it. Eleven
of the 14 say "not listed in 3A" in 3B (R1 1, R2 5, R3 5), three say
"listed" (R1 2, R2 1) although only 2B holds them. An earlier draft of this
paragraph said 11: it counted only the "not listed" answers. The number and
the sentence "plots answered not cultivated get no short-rains row"
disagree on these 14. The build follows the number (a new plot's 2B area
can only sit on its short row, Q3), the build report counts them
(`short_new_answered_not_cultivated`), and a mutant
(`drop-new-but-not-cultivated`) shows the tests pin the choice.

Q6 evidence (the pairing is established; no stop). The UPD Basic
Information Document (`2008-15/Documentation/NPS_UPD_Basic_Information_Document.pdf`,
p. 14, "REVISIONS TO DISSEMINATED NPS DATA"): "Two households in NPS 2012/13
were assigned an incorrect "y3_hhid" during dissemination of NPS 2012/13
data. These have been corrected in the UPD datasets but may result in
imperfect merges if using past data. CASE 1: y3_hhid = "1875-105" was
corrected to y3_hhid = "1877-001". CASE 2: y3_hhid = "2431-105" was
corrected to y3_hhid = "2432-006"." The data agree
(`scripts-tznps/counts7_r3key.py`): the original-only R3 keys are exactly
`1875-105` and `2431-105`, the UPD-only keys exactly `1877-001` and
`2432-006`; the one R3 plot household outside the cover is `1875-105`
(1 plot in 2A, none in 2B); `1877-001` holds no plot under its own key in
the original release, so the rename cannot collide; it is on UPHI lines
2907 and 7372 of the round-3 cover. `2431-105` has no plot.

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
  (1 household, 1 plot; an old side of a p. 14 correction, §4.5). Ambiguous canonical households under `updated_ids`:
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
- `Feature('plot_features')(market='Region')`, warm, base vs probe: 579,455
  rows both; index `[country, t, i, plot_id, m]` vs `[..., season, m]`;
  equal per-country counts and dtypes; `assert_frame_equal` after dropping
  `season`; 8,906 rows with `m` NA on both sides. The same one warning and
  one attr are added; nothing else differs (`scripts-tznps/cmp_market.py`).
  Other kwargs (`currency=`, `numeraire=`, `labels=`) were not run.
- Other readers of the registration (`rg` for `_canonical_index_levels`,
  `_canonical_index_level_aliases`, `missing_level_sentinels` outside
  `feature.py`): Site I (`country.py` ~6151) and `bench/null_index_census.py`
  inspect only levels the frame carries, so nothing changes;
  `country.py:1324` reads `assets` only; `transformations.py` does not read
  `index_info`. One reader moves: `bench/feature_audit/scan.py`
  `_country_rows` returns `canonical=None` when a Country frame lacks a
  canonical level, so the harness's `row_conservation` check (4) stops
  running for `plot_features` in all 23 countries until each serves `season`
  or the harness learns the sentinel. That is already how it treats
  `crop_production`, `plot_labor` and `plot_inputs` for the countries without
  a season. Not measured: whether that check fires for `plot_features` on
  base; `make matrix` grading (not rerun).
- Targeted tests under the probe: 1,025 passed, 11 skipped, as on base
  (below).

### Questions that stop the build

**Q1. Registration (the follow-up asked me to stop here).** Measured above:
no hash and no Country frame moves; `Feature` (default and `market=`) keeps
every country and every row, adds a constant `season = unknown_season` level
to the 22 other countries, and adds one warning and one attr to every call;
the audit harness's row-conservation check stops running for this table; the
15 targeted test files pass unchanged (1,025 tests). Proposed default:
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
`nb_plots` counts rows. Repeating Area on both season rows counts the area
of every plot with a short-rains row twice in `farm_size` (2020-21: 845
plots in 581 households; it does not double a household's total unless
every plot has a short row) and changes `yield_kg` and `fertilizer_rate`,
unless those transforms learn about `season` (a `transformations.py`
change).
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
2019-20 / 2020-21 Area values (6 and 17 zero-GPS plots). Default: (a).
Either way the served 2019-20 and 2020-21 frames change beyond the new
level: (a) adds a `Derivation` column (and its `attrs` summary) to every
row, (b) changes Area values. So D5's "frame-equal after dropping
`season`" holds only if Q4 is answered "leave the modern rule unregistered",
which CLAUDE.md calls a defect.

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
3); same rule proposed for R1-R3. A new short-rains plot in R1 or R3 has
two candidate Tenure fields in 3B: the ownership-status question (answered
85 and 26 times) and the short-season acquisition question (`s3bq67` 77,
`ag3b_78` 18). Proposed: ownership status, the same question as 3A, so a
round's two seasons are coded alike; the acquisition answer is not served
in this stage. Confirm or amend.

**Q6. The R3 plot household under a corrected key.** It is one of the two
old sides of the UPD guide's p. 14 `y3_hhid` corrections (§4.5), with 1 2A
plot. Holding it for review, as the #449 bridge does, drops a plot whose
household exists in the UPD under its corrected key. Options: (a) hold it
for review (the #449 precedent; 1 plot not served); (b) map it to its
corrected key, which needs the guide's old-to-new pairing recorded in the
library first (not recorded today; `CONTENTS.org` identifies the two old
and the two new keys, not which goes with which). Default: (a) in this
stage, and record (b) as a follow-up.

**Q7. Season spellings (follow-up ruling 1 says reuse existing values).**
No country serves a long/short-rains season, so there is nothing to reuse
across countries. Within Tanzania, #2127's `examples/tanzania_nps/seasons.tsv`
spells them `long` / `short`; GhanaSPS and Uganda use single tokens
(`major`/`minor`, `A`/`B`). The ruling's words are "long rains" and "short
rains". These become index keys in six waves and every later plot table.
Proposed: `long rains` / `short rains` as ruled; confirm, or choose
`long` / `short` to match #2127.

### Decisions recorded with precedent (not asked)

- **D1. Season name:** `season`, reusing the canonical level and its
  sentinel. Values `long rains` / `short rains` (Q7). NPS uses "long rainy season" also for the single
  season of unimodal regions; served as the section says.
- **D2. `t` mapping:** R1 → 2008-09, R2 → 2010-11, R3 → 2012-13, R4 Refresh
  and Extended → 2014-15, emitted by `2008-15/_/plot_features.py`. Not a
  `Logical Table Waves` entry (D6).
- **D3. Refresh vs Extended:** disjoint `i`; distinguished in the served
  frame by a `SourceMember` column naming the release member (precedent
  `plot_geovariables`). Extended is read through the #2127 source view, not
  a registered wave.
- **D4. Keys:** `i` = the round's native household key, kept only on exact
  cover membership (the 1 R3 non-member is Q6); framework `id_walk` after. `plot_id` = native `plotnum` text.
  No plot linkage across rounds is attempted.
- **D5. Coverage:** 2008-15 serves no `plot_features` today and has no UPD
  plot rows, so original-release rows cannot collide with UPD rows. The
  modern waves gain the level and short rows by ruling; their existing
  long-rains rows should be frame-equal after dropping `season`, except
  for what Q4 decides (a `Derivation` column or changed Area values).
- **D6. Build route (to be measured with a stub before the builder):**
  retire `plot_features` from `Independent Wave Leaves` and add
  `2008-15/_/plot_features.py`. NOT a `Logical Table Waves` entry:
  `LogicalTableWave.data_scheme` keeps a listed table only in the listed
  years, so listing the four rounds would drop the table from 2019-20 and
  2020-21. `plot_geovariables` needs an entry only because round 4 has no
  geo module; all four rounds produce plot rows. Cost: the #1831
  cooperative publication (`OWNED_WAVE_LEAVES`) no longer covers this table;
  re-enrolment with a positive shared-folder leaf (Nigeria `2023-24`
  precedent) is a residual. If the route needs `country.py`
  (`_owned_tanzania_upd_absences`), raise it with the coordinator first.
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

### Build (`05af0febd`)

- `T/_/tanzania_nps_plots.py` (new): one builder for rounds 1-4 and
  Extended, and `modern_plot_features` for 2019-20 and 2020-21. Members are
  read through `WaveSources` and pinned by md5 (20 members plus the UPD
  cover). Key handling: rows without a plot key are counted and withheld;
  a household is kept only on exact `(round, hhid)` membership in the UPD
  cover, after the two BID p. 14 corrections; the framework walks it.
- `T/2008-15/_/plot_features.py` (new), the two modern wave scripts
  rewritten onto `modern_plot_features` (their long rows are frame-equal to
  base), the concatenator gains `2008-15`; `plot_features` leaves
  `Independent Wave Leaves`; `data_scheme.yml` index
  `(t, i, plot_id, season)` and a `SourceMember` column.
- `T/_/categorical_mapping.org`: `harmonize_tenure_status` (R1-R3, Q5).
- `T/_/derivations.yml`: `area-farmer-estimate` (Q4) and
  `y3-hhid-upd-correction` (Q6), each with a function and an inputs
  callable.
- `lsms_library/data_info.yml`: the `season` level and sentinel (Q1), the
  `SourceMember` column.
- Tests: `tests/test_gh2097_tanzania_nps_plot_features.py` (new) and four
  existing Tanzania plot test files adjusted (below).

### Findings bearing on later tables (#2106-#2121)

#2106, #2115, #2116 (labour); #2111, #2118 (inputs); #2119 (perennial
years); #2112 is Nigeria; #2108 Uganda. For `plot_features`: #2113 (keys,
counted above), #2117 (area, Q4), #2120 (fallow years; `Fallow` reads use
status only), #2121 (EA offsets, unused), #2107 (season wording), #2105
(weights; not used here).

---
### Phase 3: verification

*Superseded in part by Phase 4 (below): the short-rains counts of 2019-20
and 2020-21, code 11, the #1831 xfails and the statement that the race was
not reproduced on real data.*

All at `05af0febd` unless named, cold, in private data roots on n0228
(job 43595150). Scripts in `scripts-tznps/`, outputs in
`out/tznps-{mbase,mhead,f2base,f2head,h2base,h2head,h2pos,smut,t4}/` and
`out/tznps-{cmpt.txt,cmpxf.json,cmpf.json}`.

**Served frame** (`acc3.py`). 40,927 rows; index `(i, t, v, plot_id,
season)` unique. Rows / households:

| t | WB | long rains | short rains |
|---|---|---|---|
| 2008-09 | 76 | 5,128 / 2,284 | 1,407 / 797 |
| 2010-11 | 1050 | 6,038 / 2,630 | 1,408 / 770 |
| 2012-13 | 2252 | 7,447 / 3,300 | 1,692 / 957 |
| 2014-15 | 2862 | 4,275 / 2,090 | 1,608 / 960 |
| 2014-15 | 3455 | 1,359 / 622 | 466 / 274 |
| 2019-20 | 3885 | 2,305 / 1,087 | 389 / 263 |
| 2020-21 | 5639 | 6,560 / 2,929 | 845 / 581 |

- Short rows by kind (build report): continuing cultivated R1 1,318, R2
  1,367, R3 1,665, Refresh 1,592, Extended 460; new on 2B 86 / 38 / 27 /
  16 / 6; new in 3B only 3 / 3 / 0 / 0 / 0; new answered "not cultivated"
  3 / 6 / 5 / 0 / 0 (all on 2B); 2B plots with no 3B row 2 (R1).
- Area: 0 plots carry Area on more than one row. Rows with Area / with the
  estimate key, by member: R1 2A 5,126 / 4,271, 2B 86 / 74; R2 2A 6,031 /
  1,312, 2B 38 / 22; R3 2A 7,446 / 2,064, 2B 27 / 18; Refresh 2A 4,273 /
  1,374, 2B 16 / 12; Extended 2A 1,357 / 468, 2B 6 / 5; 2019-20 long 2,030 /
  750; 2020-21 long 5,602 / 1,873. Short rows from 3B, and modern short
  rows: no Area.
- Lasting attributes on short rows come only from a 3B answer: R1 3B-only
  rows 3 of 1,321 with Tenure (the three new-by-3B plots), R2 3 of 1,370,
  R3, Refresh, Extended 0. 2019-20 192 of 389 (the attached answers);
  2020-21 845 of 845.
- Modern reports: 2019-20 3B answers 215, attached 192, not served 23
  (roster gate no), selected without an answer 197, masked 197. 2020-21
  3B answers 845, all attached.
- Owned / Certificate (long rains, True / False / NA): R1 4,297 / 829 / 2,
  377 / 4,749 / 2; R2 5,136 / 902 / 0, 639 / 5,399 / 0; R3 6,314 / 1,132 /
  1, 1,034 / 6,411 / 2; R4 both samples 4,113 / 1,509 / 12, 921 / 4,701 /
  12. Modern long rows as base, including the pre-existing quirk that
  Certificate is False where Owned is NA (2019-20: 275 Owned NA, 1
  Certificate NA; 2020-21: 961 and 0).
- Gate labels (`pyreadstat` metadata): `ag2a_05a` in both modern rosters,
  "Has any household member cultivated this field also in the short rainy
  season?"; 2020-21 `ag3b_00` "Was plot cultivated in short rainy season
  2019 or 2020?"; 2019-20 3B has no `ag3b_00`.
- Round-4 parity with `plot_features_for_wave` on the 2862 and 3455
  members: every column equal on 4,275 and 1,359 plots except Owned and
  Certificate on 10 and 2 rows, all acquisition code 11 (WB: missing). The
  reference function's other 1,262 and 367 rows are the no-plot-key lines.
- Acquisition code 11 (native, `chk11b.py`). Round 4: 10 Refresh and 2
  Extended 3A plots, none in 3B; all 12 leave both title questions blank
  (`ag3a_28a`, `ag3a_28d`), so Certificate is NA because unanswered, and
  the reference's False comes from forcing it where Owned is False. Modern
  waves: 2019-20 3A 85 of 2,030 answers (28a blank, 28d answered for 84),
  3B 2 of 215 (one gate yes, served; one gate no); 2020-21 3A 51 of 5,599
  (28d answered for all 51), 3B 6 of 845 (all served). Served there as not
  owned: 85 and 51 long rows (unchanged), 1 and 6 short rows (new); round 4
  serves it NA (Q5).

**Joins.** Every served `(t, i)` is in `sample()` (0 outside). `v` NA:
134 rows (95 long, 39 short) of 50 Extended households in 2014-15;
`sample()` itself has `v` NA for 59 households in 2014-15 (CONTENTS
"Region 2014-15 (59)", GH #323), strata 7 (29), 13 (17), 9 (5), 15 (4),
8 (3), 16 (1). `v` absent from `cluster_features`: 2019-20 only, long 67
rows / 38 households / 29 ids (unchanged from base), short 13 / 9 / 7
(split-offs, same CONTENTS entry). `plot_geovariables` keys absent from
`plot_features`: 5 in 2008-09 (M2/M3 plots the 2A roster lacks, #2113), 0
in 2010-11 and 2012-13. `derivation_inputs`: `area-farmer-estimate` 33,285
input rows; all 12,243 keyed rows join (2008-09 4,345, 2010-11 1,334,
2012-13 2,082, 2014-15 1,859, 2019-20 750, 2020-21 1,873);
`y3-hhid-upd-correction` 3 input rows, its 1 keyed row joins.

**Read-time screens on the served frame.** Site Q, 2008-09 only: one area
above the scale (06010120011568 M2, 242.8 ha, 120x the p90) and three
below (0.0004 and 0.001 ha). Site I: 134 NaN `v` rows (above). Site C:
`ClusterIdentityWarning` over three boundaries (2010-11 → 2012-13: 82
cluster ids renumbered, 591 of 2,904 linked households), the boundaries
Tanzania's `sampling.yml` declares.

**Other Tanzania tables, base `4342a8ebd` vs head** (`compare.py`): all 25
other tables EQUAL (anthropometry, assets, cluster_features,
community_cluster_xwalk, community_prices, crop_production, food_acquired,
food_coping, food_expenditures, food_prices, food_quantities,
household_characteristics, household_geovariables, household_roster,
housing, individual_education, interview_date, life_satisfaction,
livestock, people_last7days, plot_geovariables, plot_inputs, plot_labor,
sample, shocks). `plot_features`: 8,865 → 40,927 rows; its 2019-20 and
2020-21 long rows equal base in every base column.

**Plot-grain transforms** (`xf.py`, `cmp_xf.py`): `farm_size`, `yield_kg`
and `fertilizer_rate` equal base on 2019-20 and 2020-21 (3,897, 5,689 and
725 rows). `yield_kg` and `fertilizer_rate` are the same with and without
the four rounds (5,689 and 725 rows); `farm_size` gains them (14,851
rows). `nb_plots` counts plot-seasons: +389 in 263
households (2019-20), +845 in 581 (2020-21). Every transform's index is
unique.

**`Feature('plot_features')`** (`fh.sh`, `cmp_f2.py`). 579,455 → 611,517
rows; index gains `season`. The other 22 countries' `Country` frames are
`assert_frame_equal` to base, and their 570,590 `Feature` rows equal base
once `season` (all `unknown_season`) is dropped. Tanzania: 33,112 long,
7,815 short. New warnings: the four Tanzania ones above, the canonical
alignment `UserWarning`, and the population warning counts 41 national
waves where it counted 37. Warm-gated tests in the same roots: 494 passed,
24 skipped, base and head, identical skip lists.

**Hashes** (`hashprobe.py` / `hashcmp.py`; `h2base` `4342a8ebd`, `h2head`
`05af0febd`, `h2pos` = head plus a no-op line in `df_data_grabber`): base
→ head 27 of 559 table hashes, 162 of 2,345 wave hashes, all Tanzania; 0 of
45 `build_transforms_fingerprint`, 0 of 38 `framework_imports_fingerprint`.
Positive control: 559 / 559, 2,315 / 2,345 (30 `None` both sides), 45 / 45,
11 / 38.

**Tests and mutants at the head** (`t4.sh`, step `tznps-t4`): the working tree clean at
`05af0febd`. Config mutants (`mut.py`), each against its own test: all 15
killed (drop-new-plots, drop-new-but-not-cultivated, copy-3a-attributes,
area-on-both-seasons, r4-code-11-false, r3-no-title-is-title,
empty-corrections, no-correction-key, no-area-clamp, no-modern-guard,
no-unasked-mask, gate-ignored, registration-reverted, checksum-altered,
tenure-status-code); the unmutated control passes (10 passed). Then 20
files, `-n 6 --dist=loadfile`, BLAS pinned: the 15 files of the design
run, plus `test_gh2097_tanzania_nps_plot_features`,
`test_gh1288_tanzania_plot_features_module`,
`test_gh1831_tanzania_plot_mixed_upd_publication`, `test_derivations` and
`test_categorical_mapping_resolution`: **1,136 passed, 12 skipped, 4
xfailed, 0 failed**. Skips: warm-cache gates (Malawi and Uganda in
`test_863_transforms`; crop_production, plot_labor and plot_inputs in
`test_feature_canonical_index`) and `LSMS_EXPECTED_ROOT` unset. The 4
xfails are the #1831 late-singleton cases (below). The earlier run on the
uncommitted tree (`tznps-t2`, 1,128 passed) predates the narrowed xfail and
is superseded.

Wider sweep (`t5.sh`, step `tznps-t5` at `7e701c466`, tree clean, `-n 10
--dist=loadfile`): every other test file that names `plot_features`,
`Independent Wave Leaves`, `OWNED_WAVE_LEAVES`, `tanzania_nps_plots`,
`missing_level_sentinels`, `index_info`, `SourceMember` or Tanzania, 185
files (`scripts-tznps/extra_tests.txt`): **6,292 passed, 106 skipped, 4
xfailed, 0 failed** in 47 minutes. Skips are cache-warm gates (35 lines in
`test_sample`, 9 in `test_gh866`, Tanzania `interview_date` and 2020-21
`crop_production` not warm, and others); the xfails are `test_sample`'s
four countries without weights. `7e701c466` differs from `05af0febd` only
in `CONTENTS.org` and this ledger.

Served mutants (`smut.py`, `smut2.py`, tests marked `requires_s3`), each
killed: derivation registration reverted; Extended dropped; Area on both
season rows; no cover correction; `derivation_inputs` returning long rows
only. Control: the gh2097 and gh1831 plot tests 20 passed, 4 xfailed (the
#1831 late-singleton cases, below).

**Subset and ordering requests on real data** (`subset.py`, step
`tznps-sub` at `7e701c466`, every call a fresh process, each frame compared
with the cold all-waves frame above):
- Six cold roots, one `plot_features(waves=[w])` each: every one equals
  its wave's slice (6,535, 7,446, 9,139, 7,708, 2,694 and 7,405 rows; only
  its own `t`). The four logical waves of `2008-15` included.
- One root, singletons in sequence (2012-13, 2008-09, 2014-15, 2010-11,
  2019-20, 2020-21), then all waves, then 2010-11 again: every frame equal.
  Each new singleton warns `CacheRebuildWarning` and rebuilds the union of
  the cached and requested waves (the #891 manifest); the all-waves call
  then reads the cache (3.4 s, 40,927 rows, equal), and so does the last
  singleton.
- One root, all waves first (40,927, equal), then 2014-15 and 2019-20:
  each equal, only its own `t`, read from the cache.

**#1831 publication, measured on its fixture** (`out/tznps-t3`, the four
late-singleton cases without the xfail): a late singleton call replaces the
wider same-key `var/plot_features.parquet`, which then covers its own wave
only (`['2020-21'] != ['2019-20', '2020-21']`). The test now xfails exactly
that outcome, imperatively, and passes anything else. With the coverage
manifest, a narrowed file makes the next wider request rebuild; sequential
requests on real data (above) serve the right rows in either order. The
fixture's race (a single-wave call finishing after a wider build) was not
reproduced on real data.

**Merge-tree** (`git merge-tree --write-tree`, read-only, head `4ff2c33fd`).
GitHub development `8034b77db` (fetched 2026-12-21, PRs to #2229): clean;
it also edits `data_info.yml` (Ethiopia `crop_production` columns), in
other hunks. All 44 other `sweep/*` tips on the mirror: clean except
- `sweep/framework-20261220`, `sweep/framework-g123-20261220`,
  `sweep/framework-g13-fix-20261221`: one conflict, the signature of
  `test_actual_plot_features_uses_exact_declared_source` in
  `tests/test_gh1288_tanzania_plot_features_module.py`. They add the
  `fresh_process_fingerprints` fixture; this branch drops `amounts`.
  Resolution: `(fresh_process_fingerprints, stock, tmp_path, monkeypatch,
  wave, row, names)`. Each is clean against development.
- `sweep/followups-20261219`, `sweep/review-followups-20261219`: conflicts
  in metrology docs and Uganda files that they also have against
  development; none in a file this branch touches.
`agw-docs`, `framework` and `missing-code-decisions` also edit
`T/_/CONTENTS.org`; each merges cleanly with this entry.
`git diff --check`: clean.

### Phase 4: the four review rulings (`b2ef6f40e`, `9779cb440`), merge `53494d065`

**Implementation.**
- Ruling 1 (`tanzania_nps_plots.modern_plot_features`, `gates=(roster_var,
  module_var)`): the short rows are the ordered union of the roster's
  `ag2a_05a == 1` and the module's yes. 2020-21's module yes is
  `ag3b_00 == 1`. 2019-20's 3B has no `ag3b_00`, so a 3B row with any
  answer to the columns this table reads is the module's yes (in 2020-21
  that reading and `ag3b_00` select the same 845 plots). `SourceMember`
  names the roster member, the 3B member, or both joined by
  `derivations.MULTI_SEP` (`+`), so one column holds both (no companion
  column). New report keys: `roster_yes`, `module_yes`, `module_rule`,
  `both`, `roster_only`, `module_only`.
- Ruling 2: no code change; the module docstring and CONTENTS say the 14
  plots are included in "cultivated + new".
- Ruling 3 (`tanzania.plot_features_for_wave`, used only by Tanzania's two
  modern wave scripts and `modern_plot_features`): acquisition 11 gives Owned
  NA; Certificate keeps its title answers; it is still forced False where
  Owned is False, and where the acquisition answer is blank (kept from
  before; the WB code leaves that missing, listed as a residual).
- Ruling 4, the mechanism extended (read first: `_country_publication.publish`,
  `Country._aggregate_wave_data.finish_ordinary_waves`, `_OwnedWaveScope`,
  `_owned_tanzania_upd_absences`, and `tests/test_gh1831_*`). `publish()`
  admits a write only when it grows the country file's wave coverage in the
  same generation, or heals a degraded file; it is reached only from
  `finish_ordinary_waves` for cooperative provenance (`YAML_WAVES`,
  `OWNED_STANDALONE`, `OWNED_WAVE_LEAVES`, `OWNED_WITH_PHYSICAL_ABSENCES`).
  `OWNED_WAVE_LEAVES` needs every attempted wave to be an owned leaf:
  `_OwnedWaveScope.admits()` checks an `Independent Wave Leaves` entry whose
  `make` equals `_wave_leaf_make_digest(Makefile)` and whose
  `scripts[folder]` equals the wave script's sha256 (plus no MAKEFLAGS
  variables, Linux, GNU make, no `Wave` method for the table). A folder with
  several logical visits is handled by `hold_shared_slots` /
  `open_ordinary_sibling`, as for Nigeria's two-visit `2023-24`. Stage 1 had
  left the registry because the reviewed Tanzania enrolment
  (`_owned_tanzania_upd_absences`) proves that `2008-15` produces NOTHING
  (`absent_alias_groups`), which is no longer true. The fix enrols
  `plot_features` with all three physical folders as owned leaves and no
  absent alias; `_owned_tanzania_upd_absences` then returns the empty set
  for it (its `absent_alias_groups` check fails), which is what we want.
  Config only (`data_scheme.yml`); no `country.py` edit. The alternative, a
  generic script-path guard in `finish_ordinary_waves`, is a corpus re-warm
  (control below), so it was not built. Scope: Tanzania `plot_features`
  only.

**Hashes** (`hashprobe.py` / `hashcmp.py`, fresh probes).

| comparison | tables | waves | btf | fwimp |
|---|---|---|---|---|
| base `4342a8ebd` -> head `9779cb440` (`h4base`, `h4head`) | 27 / 559, Tanzania | 162 / 2,345, Tanzania | 0 / 45 | 0 / 38 |
| `261386124` -> + rulings 1-3 (`h3base`, `h3rul`) | 27, Tanzania | 162, Tanzania | 0 | 0 |
| + rulings -> + #1831 entry (`h3rul`, `h3iwl`) | 27, Tanzania | 0 | 0 | 0 |
| development `d84f5ee6d` -> merged head `53494d065` (`h5dev`, `h5merge`) | 27, Tanzania | 162, Tanzania | 0 | 0 |
| head -> head + no-op in `finish_ordinary_waves` (`h4pos`) | 559 / 559 | 2,315 / 2,345 | 45 / 45 | 0 / 38 |
| head -> head + no-op in `df_data_grabber` (`h4pdg`) | 559 / 559 | 2,315 / 2,345 | 45 / 45 | 11 / 38 |

The #1831 change is Tanzania-only; no stop. A generic fix in
`finish_ordinary_waves` would move every table, wave and build fingerprint.

**#1831 on real data** (`route1831.py`; steps `tznps-rpatch` /
`tznps-rnopatch`, both at `261386124`, i.e. BEFORE rulings 1-3, with and
without an entry pinning that commit's script digests; each case a fresh
process and a cold root). Rerun at the merged head with the shipped entry:
below the table.

| case | with the entry | without |
|---|---|---|
| cold all waves (40,927 rows at that commit) | owned 2008-15, 2019-20, 2020-21; one leaf run each; no `make`; one write, admitted | `make` for all three folders; write not through `publish` |
| cold `['2008-09']` | owned 2008-15; write admitted | leaf run, not owned; not through `publish` |
| cold `['2010-11', '2020-21']` (14,851) | owned; admitted | `make` |
| race: `['2008-09']` held at its write while all waves publish | six-wave file KEPT | file narrowed to `['2008-09']` |
| race: `['2020-21']` held likewise | KEPT | narrowed to `['2020-21']` |

Rerun with the shipped entry at the merged head `53494d065` (step
`tznps-rship`, mode `shipped`: the tree untouched, `git status` empty):

| case | rows | leaves run | owned | `make` | writes | result |
|---|---|---|---|---|---|---|
| cold all waves | 41,678 | 2008-15, 2019-20, 2020-21 | all three | none | one, admitted | |
| cold `['2008-09']` | 6,535 | 2008-15 | 2008-15 | none | one, admitted | |
| race `['2008-09']` vs all | 6,535 / 41,678 | | all three | none | both admitted by `publish` | six-wave file KEPT |
| race `['2020-21']` vs all | 8,133 / 41,678 | | all three | none | both admitted by `publish` | six-wave file KEPT |

On the #1831 fixture the four late-singleton cases now pass (xfail
removed), `test_failed_declared_leaf_is_not_credited` is back to its base
expectation, and two new cases (`[old]`, `[mixed]`) race a four-round
`2008-15` stub leaf against an all-waves build. A pin test,
`test_shipped_leaves_pin_every_plot_features_script`, asserts the entry's
digests equal the shipped Makefile and the three scripts.

**Served frame at `9779cb440`** (`meas.sh` + `acc4.py`, step `tznps-m2head`,
cold): 41,678 rows (+751 against `05af0febd`: 23 module-only rows in
2019-20, 728 roster-only in 2020-21); index unique; every household in
`sample()`. Short rows 2019-20 412 / 277 households, 2020-21 1,573 /
1,014; all other cells unchanged.

| t | roster yes | module yes | both | roster only | module only | served |
|---|---|---|---|---|---|---|
| 2019-20 | 389 | 215 (any 3B answer) | 192 | 197 | 23 | 412 |
| 2020-21 | 1,491 | 845 (`ag3b_00 == 1`) | 763 | 728 | 82 | 1,573 |

By `SourceMember`: 2019-20 roster 197 rows / 137 households, both 192 /
139, 3B 23 / 19; 2020-21 roster 728 / 525, both 763 / 528, 3B 82 / 78.
Disagreements: 220 (2019-20) and 810 (2020-21). Module-only plots: roster
`ag2a_05a` 2 for all; `ag3b_03` 1 (cultivated) for all 23 in 2019-20
(whose label reads "during the long rainy season 2018" in a short-rains
module) and 78 of 82 in 2020-21 (4: 3, 3: 1). Roster-only: 2019-20's 197
have a 3B row with no answer; 2020-21's 728 answer `ag3b_00` 2 and none of
the columns read. Both waves: `3b_answers_not_served` 0, and the
roster-only rows are the masked rows (197 and 728).

Code 11 (served rows, by the raw acquisition answer): long 2019-20 85
(Owned NA; Certificate 9 True, 76 NA), 2020-21 51 (NA; 2 True, 49 NA);
short 2019-20 2 (NA; NA), 2020-21 6 (NA; 1 True, 5 NA). All were Owned
False and Certificate False before. Against base, the 8,865 modern long
rows differ ONLY in Owned and Certificate, on exactly 136 rows, all
acquisition 11. Blank acquisition: 275 and 961 long rows, Certificate False
(kept). Round-4 parity with `plot_features_for_wave` on 2862 and 3455: 0
differences in every column on 4,275 and 1,359 plots (was 10 + 2, all code
11). Against `05af0febd`: Owned and Certificate change on 85 + 51 long and
1 + 6 short rows; `SourceMember` on 192 and 763 short rows (now naming both).

Unchanged from Phase 3: Area once per plot (0 plots with two Areas);
`area-farmer-estimate` keyed rows 12,243, all joined by `derivation_inputs`;
`y3-hhid-upd-correction` 1; `v` NA 134 rows of 50 Extended households;
`v` not in `cluster_features` 2019-20 67 long rows (as base) and 14 short
(13 before); five round-1 `plot_geovariables` plots not on 2A.

**Other tables** (`compare.py` against `tznps-mbase`, the base build
reused: same commit): all 25 other Tanzania tables EQUAL. Transforms
(`cmp_xf.py`): `farm_size`, `yield_kg`, `fertilizer_rate` EQUAL on
2019-20 / 2020-21; `nb_plots` +412 in 277 households and +1,573 in 1,014.

**`Feature('plot_features')`** (`fh.sh` step `tznps-f3head`, `cmp_f2.py`
against `tznps-f2base`): 579,455 -> 612,268 rows. The other 22 countries'
`Country` frames EQUAL (570,590 rows) and their `Feature` rows EQUAL once
`season` is dropped. Tanzania 41,678 (33,112 long, 8,566 short); modern long
rows differ from base only in Owned / Certificate (code 11). Warm-gated
tests in the same roots: 495 passed, 23 skipped (base 494 / 24: one
`test_gh866` Nigeria `crop_production` warm gate ran here, a test-order
effect; the other skips are the same gates).

**Subset and ordering** (`subset.py`, step `tznps-sub2`, reference the
`9779cb440` all-waves frame): six cold single-wave roots each equal their
slice (6,535, 7,446, 9,139, 7,708, 2,717, 8,133 rows); the sequence
2012-13, 2008-09, 2014-15, 2010-11, 2019-20, 2020-21, all, 2010-11 and the
sequence all, 2014-15, 2019-20 are EQUAL at every step. The union rebuilds
after the first singleton now take 22-31 s (the first cold one 175 s),
because the owned wave leaves are reused.

**Tests at `9779cb440`** (step `tznps-t7`, tree clean): mutants
(`mut2.py`), each against its own test, 24 of 24 killed: the 14 kept from
`mut.py` (its `gate-ignored` target no longer exists) plus union roster
only, union module only, one member for both, module gate ignored, code 11
not owned, code-11 Certificate forced False (the old `where`), blank
acquisition no longer forced False, entry removed, 2008-15 leaf dropped,
stale 2019-20 digest; the unmutated control passes (11 passed). Then 23
files (the 20 of Phase 3 plus the three other `test_gh1831_tanzania_*`),
`-n 5 --dist=loadfile`, BLAS pinned: **1,172 passed, 12 skipped, 0
xfailed, 0 failed** (skips: warm-cache gates and `LSMS_EXPECTED_ROOT`).

**Not rerun in Phase 4**: the served mutants (`smut.py`, `smut2.py`),
`make matrix` and the Feature audit harness. The base frames
(`tznps-mbase`, `tznps-f2base`) are the Phase 3 cold builds at `4342a8ebd`,
the same commit, reused; every head frame was built cold at `9779cb440`.

**Merge** (`53494d065`): GitHub development `d84f5ee6d`, cloned from
GitHub into `/local/job43405246/gh-dev-20261221` (not the mirror) and
fetched from there; 57 commits past `8034b77db` (#2213, #2223, #2228,
#2229, #2232). One conflict, as predicted: the signature of
`test_actual_plot_features_uses_exact_declared_source`
(`tests/test_gh1288_tanzania_plot_features_module.py`), resolved as
`(fresh_process_fingerprints, stock, tmp_path, monkeypatch, wave, row,
names)`. Development touches no Tanzania file, Makefile or publication code;
the three script digests and the Makefile digest are unchanged after the
merge. Tests on the merged tree (`53494d065`, tree clean, BLAS pinned,
`--dist=loadfile`):
- step `tznps-t8`: mutants 24 of 24 killed, control passes; the 23 targeted
  files **1,173 passed, 12 skipped, 0 failed** (one more test than at
  `9779cb440`, from development), the resolved `test_gh1288` cases and the
  digest pin test included.
- step `tznps-t9`: the 185 other files naming `plot_features`, the leaf
  registry, the canonical index or Tanzania, regenerated on the merged tree
  (`scripts-tznps/extra_tests_merged.txt`: three development files added,
  the three other `test_gh1831_tanzania_*` moved to the targeted list):
  **6,317 passed, 106 skipped, 4 xfailed, 0 failed** in 64 minutes, `-n 8`.
  The xfails are `test_sample`'s four countries without weights; skips are
  warm-cache gates. Not comparable to Phase 3's 6,292, as the file list
  changed.
- Real-data #1831 races with the shipped entry: above (`tznps-rship`).

### Phase 5: CI fix (PR #2245, run 50979352075), merge `f15384dbf`

**What failed.** `unit-tests` and `pr-data-validation` on `a6138b3a9`:
`tests/test_tanzania_labor_singletons_20261109.py` (42 errors and
`test_labor_every_executable_ast_outside_reduction_is_frozen`),
`tests/test_tanzania_queue_refill_20261109.py` (22 errors) and
`tests/test_gh905_tanzania_signed_sums.py` (13 failures, among them
`test_repeated_coded_record_raises`). Each reads `tanzania.py`, undoes the
later reviewed edits through `restore_pre_month_audit`
(`tests/tanzania_crop_marker_oracle.py`), and asserts a whole-module sha256
(`BASE_MODULE_SHA256`, `OLD_PUBLIC_SHA256`) of the result. The digests are
the frozen #905 / #1119 dispatch bases: the reduction and plot-inputs
oracles execute that historical source, so they hold only if nothing else in
the module moved. Phase 3 and 4 ran topic-selected files (`t6`-`t9`), none
of these three; the whole unit tier was never run. That is why it slipped.

**Decision: (a), through the oracle's reviewed-inverse pattern, not by
moving a historical digest.** Evidence, on the merged tree and against both
`d84f5ee6d` and `568143654` (whose `tanzania.py` are identical): the only
top-level definition of `tanzania.py` that differs is
`plot_features_for_wave`; every other top-level statement is
AST-identical; none of `plot_labor_for_wave`, `plot_inputs_for_wave`,
`plot_labor_inputs` or `livestock_for_wave` references it. The helpers
those tests protect are byte-unchanged. Following #1045
(`_restore_pre_xwalk_clock`) and #2115 (`restore_pre_labor_gate`),
`restore_pre_plot_features_2097` pins the current function
(`PLOT_FEATURES_2097_SHA256 = 4f5a5719...c860`), reverses its three hunks
by exact text, and asserts the result equals the pre-#2097 function
(`PLOT_FEATURES_PRE_2097_SHA256 = 753dd3c5...a4e1`); it is the first step
of `restore_pre_month_audit`. No historical digest moved
(`BASE_MODULE_SHA256`, `BASE_LABOR_SHA256`, `OLD_PUBLIC_SHA256`,
`FUNCTION_SHA256` unchanged); two function pins were added. Offline check:
the inverse applied to the head module returns the `d84f5ee6d` module
byte for byte (sha256 `d73afd53...2eaf`), is the identity on that module,
and refuses an edited function. Commit `221c47498` (tests only, no build
input).

**Red, green and the guard** (step names `tzci-red`, `tzci-green`;
`-n 5 --dist=loadfile`, BLAS pinned, `LSMS_SKIP_AUTH=1`; the three files
plus `test_tanzania_crop_markers.py` and
`test_gh905_tanzania_vectorised_sums.py`, the other two users of the
oracle):
- `a6138b3a9`: 14 failed, 53 passed, 64 errors (labor singletons 42 errors
  + 1 failure, queue refill 22 errors, signed sums 13 failures): CI
  reproduced.
- `221c47498`: 131 passed, 0 failed.
- Mutants at `221c47498`, each a no-op statement `_mutant = 0` added as the
  first statement of a function: in `plot_labor_for_wave` 14 failed, 64
  errors (tripped by `LABOR_GATE_SHA256`); in `plot_features_for_wave` 14
  failed, 64 errors (tripped by the new `PLOT_FEATURES_2097_SHA256`). The
  tree was restored after each (`git status` clean).

**Merge** (`f15384dbf`): GitHub development `568143654`, fetched from GitHub
into `/local/job43405246/gh-dev-20261221` and from there; previewed with
`git merge-tree --write-tree` (clean); PRs #2225, #2246, #2239, #2227,
#2233. Development touched `country.py`, `_build_registry.py`,
`local_tools.py`, `data_info.yml` and Tanzania's `CONTENTS.org` (auto-merged),
and no Tanzania code, Makefile or the oracle file. After the merge the three
script sha256s and the Makefile digest in `Independent Wave Leaves` are
unchanged, and `plot_features_for_wave` still has the pinned digest. The
merge commit did not fire the post-commit hook; it was published to the
mirror by running that hook by hand.

**#2225 touches the owned-leaf route** (GH #2079 wave launch stamps: a
script wave parquet carries its launching parent's key, `_require_wave_stamp`
refuses one without it, and `_launch_wave_stamp` wraps the owned-leaf launch
and `_run_retained_wave_leaf`), so the hashes and the #1831 route were
re-measured on the merged head:
- Hashes (`tznps-h6dev`, `tznps-h7merge`, `tznps-h7pos`), development
  `568143654` against `f15384dbf`: 27 of 559 tables and 162 of 2,345 wave
  hashes move, all Tanzania; 0 of 45 `build_transforms_fingerprint`, 0 of
  38 `framework_imports_fingerprint`. Positive control (a no-op in
  `finish_ordinary_waves`, `poscontrol_fow.py`): 559, 2,315, 45 and 0.
- Route with the shipped entry (`tznps-rship7`, `route1831.py shipped`,
  tree clean): cold all-waves 41,678 rows, every folder's leaf owned and run
  once, no `make`, one write of six waves; cold `['2008-09']` 6,535 rows
  and cold `['2010-11', '2020-21']` 15,579 rows, each running only its own
  folders' leaves, no `make`. A `['2008-09']` (6,535 rows) or `['2020-21']`
  (8,133 rows) request held at its write while an all-waves request
  publishes: the six-wave file (41,678 rows) is kept in both (`kept=True`),
  no `make`. The same as at `53494d065` (`tznps-rship`), so #2225's stamps
  leave the protection in place.

**The whole unit tier**, as the `unit-tests` job runs it (`ci.yml`): no
path selection, `LSMS_SKIP_AUTH=1`, no AWS variables, `LSMS_S3_CREDS`
pointed at an absent file (so `conftest.aws_creds_available()` is False at
collection and every `requires_s3` test skips), BLAS pinned to 1,
`LSMS_BUILD_WORKERS=1`, an empty private data root, and
`python -m pytest -n N --dist=loadfile --timeout=600 --timeout-method=thread
--durations=25 --junitxml=...`. Output to files under `out/<step>/`.
- Merged head `f15384dbf` (step `tzunit-head2`, `-n 16`, trees clean before
  and after): **21,220 passed, 6,570 skipped, 4 xfailed, 0 failed, 0
  errors** in 35.6 minutes. The three CI files: 43, 22 and 13 passed.
- Development `568143654` (step `tzunit-dev`, `-n 12`, same recipe):
  21,194 passed, 6,572 skipped, 4 xfailed, 0 failed, in 34.5 minutes. Its
  own `unit-tests` check on GitHub: completed, success.
- Test by test (junit): the head adds 18 `test_gh2097_tanzania_nps_plot_features`
  tests (11 passed, 7 skipped as `requires_s3`), 3
  `test_gh1831_tanzania_plot_features_publication` tests and 4
  `test_gh1287_tanzania_concatenator_refusal` cases for the new 2008-15
  folder; it drops `test_late_mixed_keeps_six_visit_file[features-manual]`,
  which this PR replaced by the owned-leaf tests (Phase 4). The other change
  is 9 `test_uganda_plot_labor_flag` cases, skipped on development and passed
  on the head. Not the branch (it touches no Uganda file). Observed: after
  both runs the `LSMS_S3_CREDS` file existed (116 bytes), so something wrote
  the S3 reader credentials during the session, and those 9 tests check for
  credentials at run time (`_aws_creds_available()` inside the test), not at
  collection. Likely, not established: the writer is
  `data_access._auto_unlock_s3`, which runs when a valid WB API key is
  present, and this node's user config holds one (CI has none); which side
  ran the 9 then depends on worker order. Either way the data-free premise
  here holds only for tests gated at collection.
- The first attempt at the merged head (steps `tzunit-head`, `tznps-h6merge`,
  `tznps-h6pos`, `tznps-rship6`) never started: the merge was not yet on the
  mirror. Each was rerun under a new step name.

**Credentialed, on the final code head `ad49b290a`** (differs from
`f15384dbf` only in `CONTENTS.org` and this ledger; tree clean, fresh data
root, so every table built cold):
- step `tznps-t10` (`t7.sh`, `-n 8 --dist=loadfile`, BLAS pinned): the 24
  build mutants (`mut2.py`) each killed, the control passes; the 28
  targeted files (the 23 of Phase 4 plus the five oracle files) **1,304
  passed, 12 skipped, 0 failed** (= 1,173 + 131; skips are warm-cache gates
  and `LSMS_EXPECTED_ROOT`). This is the tier `pr-data-validation` covers for
  this table, run after #2225, including the seven
  `test_gh2097_tanzania_nps_plot_features` tests the data-free tier skips.
- step `tznps-tdoc6` (`tdoc2.sh`, the 21 files that read `CONTENTS.org` or
  the docs, data-free): 710 passed, 778 skipped, 0 failed.

**Not rerun in Phase 5**: the served-frame comparisons (`acc4`, Feature,
subset) and the 24 build mutants (`mut2.py`). The fix changes no build
input and no served byte (the hashes above move exactly as at `53494d065`);
the served-frame numbers in the PR body are `9779cb440`'s.

**For stage 2** (`plot_labor`, `plot_inputs`, which edit `tanzania.py`):
the three files above, `test_tanzania_crop_markers.py` and
`test_gh905_tanzania_vectorised_sums.py` fail on any `tanzania.py` edit
without a reviewed inverse. They are now in `t6.sh` / `t7.sh`.

## §7 Drafts for the coordinator (not posted)

### Draft PR body

Title: `Tanzania plot_features: both seasons, NPS rounds 1-4 (#2097 stage 1)`

> Addresses #2097, stage 1 of 4 (`plot_features`). Implements maintainer
> ruling A2 and its follow-ups, Q1-Q7, and the four rulings on this PR's
> review questions (all 2026-12-21).
>
> **What changes**
> - Tanzania `plot_features` is now served for 2008-09, 2010-11, 2012-13 and
>   2014-15, from the original NPS agriculture releases (WB 76, 1050, 2252
>   and 2862, and the Extended Panel 3455). Each member is pinned by its
>   md5. 2019-20 and 2020-21 are served as before except acquisition code
>   11 (below), plus their short rains and two columns (`Derivation`,
>   `SourceMember`).
> - A `season` index level, `long rains` / `short rains`, in all six waves.
>   It is registered in `data_info.yml`, so `Feature('plot_features')` fills
>   `unknown_season` for the other 22 countries; their rows are unchanged.
> - `SourceMember` names the release member of each row, so 2014-15 Refresh
>   (2862) and Extended (3455) stay distinguishable under one `t`.
> - Short-rains rows, rounds 1-4: plots cultivated in the short rains, plus
>   new plots, including the 14 new plots answered "not cultivated" (Q2,
>   ruling 2). 2019-20 and 2020-21: a plot either the roster (`ag2a_05a`)
>   or the 3B module says was cultivated in the short rains (ruling 1).
>   2020-21's module asks `ag3b_00`; 2019-20's 3B has no such question, so
>   a 3B row answering any column this table reads is the module's yes.
>   On these modern short rows `SourceMember` names the instrument(s) that
>   said yes, joined by `+` when both did; a roster-only row carries no 3B
>   answers, so its lasting attributes are NA.
> - `Area` appears once, on the row of the roster that measured the plot.
>   Lasting attributes on a short row come only from a short-season answer;
>   otherwise they are NA (Q3).
> - The GPS-else-farmer-estimate area rule is registered as
>   `Tanzania::plot_features::area-farmer-estimate`, keyed on the rows that
>   use the estimate. Values are unchanged (Q4).
> - Ownership follows the World Bank's harmonized code in each round (Q5);
>   rounds 1-3 use a new `harmonize_tenure_status` table. Acquisition code
>   11 ("other") is NA in every round (ruling 3). In 2019-20 and 2020-21,
>   136 long-rains plots (85 + 51) and 8 short-rains rows (2 + 6) are Owned
>   NA, where the long rows were "not owned". Certificate now keeps the
>   title answers for them: of the long rows, 9 + 2 move False to True and
>   76 + 49 False to NA; of the short rows, 1 is True and 7 NA.
> - Round 3's two key corrections from the UPD Basic Information Document
>   (p. 14) are recorded and registered as
>   `Tanzania::plot_features::y3-hhid-upd-correction`. One plot is served
>   because of them (Q6).
> - #1831's protection covers this table again (ruling 4): `plot_features`
>   is enrolled in `Independent Wave Leaves` with all three physical
>   folders, `2008-15` included, as owned leaves pinned by sha256. Config
>   only. A single-wave call that finishes after a wider build no longer
>   replaces the wider country file. This protects Tanzania `plot_features`,
>   not script-path tables in general, and only under #1831's admission
>   conditions (Linux, GNU Make, no `MAKEFLAGS`-style variables). Editing a
>   `plot_features` wave script or the Makefile now needs its digest
>   updated, or the table silently loses the protection (a pin test fails).
> - Tests only: the #905 / #1119 source oracles freeze the whole of
>   `tanzania.py` by digest, and the code-11 edit failed them: CI run
>   50979352075 reported 65 errors; on the compute node, 14 failures and 64
>   errors of 131 tests in the five files that use the oracle. `tests/tanzania_crop_marker_oracle.py` gains a
>   reviewed exact-text inverse of that edit, as for #1045 and #2115: the
>   current `plot_features_for_wave` is pinned, its three hunks are
>   reversed, and the result must equal the pre-#2097 function. No
>   historical digest moved. Only `plot_features_for_wave` differs from
>   development's `tanzania.py`, and none of the frozen labour, input or
>   livestock helpers calls it. A one-statement edit to
>   `plot_labor_for_wave` or to `plot_features_for_wave` still fails those
>   tests.
>
> **Measured** (cold, private roots, base `4342a8ebd`, head `9779cb440`,
> unless a line names another commit; the commits since change no build
> input but the merges)
>
> | t | long rains | short rains |
> |---|---|---|
> | 2008-09 | 5,128 | 1,407 |
> | 2010-11 | 6,038 | 1,408 |
> | 2012-13 | 7,447 | 1,692 |
> | 2014-15 Refresh | 4,275 | 1,608 |
> | 2014-15 Extended | 1,359 | 466 |
> | 2019-20 | 2,305 | 412 |
> | 2020-21 | 6,560 | 1,573 |
>
> - 41,678 rows. Every served household is in `sample()`. The index is
>   unique.
> - Short-rains union: 2019-20 roster 389, module 215 (any 3B answer), both
>   192, roster only 197, module only 23; 2020-21 roster 1,491, module 845
>   (`ag3b_00`), both 763, roster only 728, module only 82.
> - The other 25 Tanzania tables are frame-equal, base against head. The
>   2019-20 and 2020-21 long-rains rows equal base in every existing column
>   except Owned and Certificate on the 136 acquisition-11 rows.
> - `farm_size`, `yield_kg` and `fertilizer_rate` are unchanged on
>   2019-20 and 2020-21. `nb_plots` now counts plot-seasons (+412, +1,573).
> - `Feature('plot_features')`: the other 22 countries' 570,590 rows equal
>   base once `season` is dropped.
> - Hashes: 27 of 559 table and 162 of 2,345 wave hashes move, all
>   Tanzania; no `build_transforms_fingerprint` or
>   `framework_imports_fingerprint` moves. The #1831 entry alone moves the
>   27 Tanzania table hashes and nothing else. Against development
>   `568143654`, the head merged with it (`f15384dbf`) moves the same 27 and
>   162, Tanzania only, and 0 of 45 and 0 of 38 (as against `d84f5ee6d` at
>   `53494d065`). Positive controls: a no-op in `df_data_grabber` moves 559,
>   2,315, 45 and 11 of 38 (at `9779cb440`); a no-op in
>   `finish_ordinary_waves` moves 559, 2,315, 45 and 0 (at `f15384dbf`).
> - #1831 on real data, with the shipped entry, at `f15384dbf` (after
>   #2225's wave launch stamps): a `['2008-09']` or `['2020-21']` request
>   held at its write while an all-waves request publishes leaves the
>   six-wave file (41,678 rows) in place; cold builds run each folder's
>   leaf once and no `make`. The same at `53494d065`. Without the entry
>   (measured at `261386124`) the same races narrow the file to one wave.
> - Single-wave and all-wave requests, cold and warm, in either order, each
>   equal the all-waves frame's slice.
> - Tests: 1,172 passed, 12 skipped (warm-cache gates), 0 xfailed across 23
>   files at `9779cb440`; 24 mutants each killed. On the tree merged with
>   development `d84f5ee6d` (`53494d065`): 1,173 passed, 12 skipped across
>   the same 23 files, the 24 mutants killed again, and 6,317 passed, 106
>   skipped (warm-cache gates), 4 xfailed (countries without weights) across
>   the 185 other test files that name `plot_features`, the leaf registry,
>   the canonical index or Tanzania.
> - The whole unit tier, as `unit-tests` runs it (data-free,
>   `--dist=loadfile`, `--timeout=600`), on the head merged with
>   development `568143654` (`f15384dbf`): 21,220 passed, 6,570 skipped, 4
>   xfailed, 0 failed. Development alone: 21,194 passed, 6,572 skipped, 4
>   xfailed.
> - Credentialed and cold, at `ad49b290a` (after #2225): the 23 targeted
>   files plus the five that use the `tanzania.py` oracle, 1,304 passed, 12
>   skipped (warm-cache gates), 0 failed; the 24 mutants killed again.
>
> **Residuals** (in the CONTENTS entry): in 2019-20 and 2020-21 a plot with
> no acquisition answer (275 and 961 long rows) is still served Certificate
> False, as before; the WB code leaves it missing. 134 rows of 50 Extended
> households carry `v` NA, as `sample()` does for them; 81 rows of 2019-20
> split-off households carry a `v` not in `cluster_features`; Site Q names
> four round-1 areas; five round-1 `plot_geovariables` plots are not on the
> 2A roster (#2113); 2019-20's 3B use question is labelled "long rainy
> season 2018"; `make matrix` and the Feature audit harness were not rerun.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)

### Draft: narrowed #2097 body (replaces "Remaining")

> ## Remaining (ruled 2026-12-21: A2, its follow-ups, Q1-Q7 and the four stage-1 review rulings)
> Serve the long and short rains from the original NPS releases, in all
> four rounds, keeping 2014-15 Refresh and Extended distinguishable.
> - [x] `plot_features`: PR #NNNN (`sweep/tanzania-nps-plots-20261221`).
>   Season index level, short-rains rows (union of roster and module in
>   2019-20 and 2020-21), Area once, the area derivation, WB ownership with
>   acquisition 11 NA in every round, the round-3 key corrections, and
>   #1831's publication protection (owned leaves in all three folders).
> - [ ] `crop_production`, then `plot_inputs`, then `plot_labor`, one PR
>   each, rounds 2-4 before round 1. The hired-labour gate (A1) and #2116
>   bind `plot_labor`. Each needs its own #1831 enrolment once `2008-15`
>   produces it (today all three are enrolled with `2008-15` as an absent
>   alias).
> - Open from stage 1: a modern-wave plot with no acquisition answer is
>   served Certificate False (275 and 961 long rows), where the WB code
>   leaves it missing.
> - The acceptance checklist (#2106-#2121) is tracked in #MMMM.

### Draft: acceptance-checklist issue split from #2097

Title: `Tanzania NPS original releases: acceptance checklist for the plot tables (#2106-#2121)`

> Split from #2097. Each Tanzania plot table built from the original NPS
> releases (WB 76, 1050, 2252, 2862, 3455) should state how it handles each
> finding below before it merges. Status after stage 1 (`plot_features`,
> PR #NNNN):
>
> | issue | finding | binds | status |
> |---|---|---|---|
> | #2105 | Extended weights differ, UPD vs Extended release | any weighted use | not used by the plot tables |
> | #2106 | 2008-09 hired-day columns, sex labels reversed | `plot_labor` | open |
> | #2107 | 2014-15 `ag3b_76` labels name 2011 and 2012 | short-rains crop and input tables | `plot_features` does not read it |
> | #2111 | 2010-11 organic fertilizer Q42 labelled currency | `plot_inputs` | open |
> | #2113 | entries outside the plot rosters | every plot table | `plot_features`: rows without a plot key counted and withheld; five round-1 `plot_geovariables` plots are not on 2A |
> | #2115 | hired labour contradicts or leaves task days | `plot_labor` | open |
> | #2116 | 2008-09 99-day family responses | `plot_labor` | open |
> | #2117 | crop shares and extreme harvested areas | `crop_production`; area rule | `plot_features`: GPS-else-estimate registered as a derivation |
> | #2118 | Refresh chemical fields and seed units | `plot_inputs` | open |
> | #2119 | 10,579 impossible perennial years | `crop_production` | open |
> | #2120 | fallow duration and last year | `plot_features` | `Fallow` reads use status only; duration not served |
> | #2121 | EA offset file keys | geovariables | not read by the plot tables |
>
> For each table, the acceptance report also gives: coverage by round,
> sample and season; key uniqueness; joins to the UPD `i` and `sample()`;
> agreement with `cluster_features`; other Tanzania tables frame-equal,
> base against head, measured cold.

### Close comments

None. No issue closes in this stage; #2097 stays open.

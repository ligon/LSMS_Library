# Prior-Art Ledger -- Uganda U15 (a'): the 2018-19 unchanged-household carry (sweep 2026-12-20)

> Per-task ledger. Inherits `STANDING.md`, `CLAUDE.md` and the canonical
> `lsms_library/data_info.yml`; cites them rather than copying.

**Search tier used:** ripgrep + git. The GitNexus MCP server did not connect
this session (`CONNECTION_CLOSED`), so every blast-radius sweep below is `rg`
over `lsms_library/`, `bench/` and `tests/`, the substitute CLAUDE.md names.

**Base:** `044fd8dfb` (PR #2206, branch `sweep/uganda-rulings-20261220`, under
independent review at that head; this lane adds no commit to it). Branch
`sweep/uganda-u15-20261220`, worktree `/local/job43405246/wt2/uganda-u15`.
The PR opens after #2206 merges.

**Ruling.** G11 (`backlog-20261218/packet/DECISIONS.org`, 2026-12-20, late
afternoon): "Uganda U15: *Farm-level row, consumers adjusted* -- one
`plot_id='Farm-level'` row per qualifying household in `plot_features` (892
households), registered derivation; `nb_plots` and Site Q skip Farm-level
rows. Follow-up branch on top of PR #2206." The design, its counts and the
options were in the rulings ledger (round 2, U15; CONTENTS entry "designed,
not built").

## §1 Task, restated

Serve one `plot_id='Farm-level'` row in Uganda 2018-19 `plot_features` for each
of the 892 households that pass the round-2 gates, carrying the total served
2015-16 `Area` of the household the tracking key names. Register it as a
derivation (the `Derivation` stamp, an entry in `Uganda/_/derivations.yml`,
and an `inputs` callable). `transformations.nb_plots` must skip Farm-level
rows. Site Q's `plot_features.Area` screen must skip them in both tails.
Measure the effect per wave, `farm_size`, every other Uganda table, the
consumers that see the row, and the hashes. Merge-tree against the a5,
input-partial and framework lanes.

## §2 Existing machinery

| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| `plot_features_for_wave` | `Uganda/_/uganda.py` | AGSEC2A/2B parcels; `Area` GPS-first, else the estimate, 2,500-acre clamp | extend: the area rule moved to `_served_area_acres`, which both the parcel rows and the carry call |
| `_format_agsec_hhid`, `format_id` | `Uganda/_/uganda.py`, `local_tools` | household and parcel ids as `plot_features` serves them | reuse |
| `_tracking_links` | `Uganda/_/uganda.py` | the raw `GSEC1` `hhid` / `t0_hhid` read for the #689 ea inheritance | not reused: the 2018-19 script reads `GSEC1` itself through a string literal, so `Wave._input_hash` covers the file |
| `_add_derivation`, `_FARM_LEVEL` | `Uganda/_/uganda.py` | stamps a key on masked rows (a row already carrying a key carries both, `union_keys`); the sentinel | reuse |
| `_uganda_cover` | `Uganda/_/uganda.py` | country-module source read | reuse (the `inputs` callable) |
| `farm_size`, `nb_plots`, `_PLOT_FARM_LEVEL`, `_resolve_plot_level`, `_level_or_column` | `transformations.py` | household land and plot counts | extend `nb_plots`; `farm_size` unchanged (sums the row, by design) |
| `_screen_cells`, `implausible_quantities`, `audit_quantities`, `audit_near_zero` | `quantity_audit.py` | Site Q upper and lower tails | extend `_screen_cells` (one place serves both tails and the predicate) |
| derivation registry | `lsms_library/derivations.py`, `Uganda/_/derivations.yml` | key grammar, record fields, `derivation_inputs` | reuse; new record in the country file (the framework file is another lane's) |
| Independent Wave Leaves pins | `Uganda/_/data_scheme.yml` | sha256 per wave script | re-pinned for 2018-19 |

## §3 Invariants in force (cited, not copied)

- `data_info.yml`, Index Info: `Farm-level` is a structural sentinel, and a
  count of plots drops every such row. `plot_features` already declares
  `Derivation` (optional), so the canonical file needs no edit.
- CLAUDE.md "Derived Values": a key names an operation; stamp the column in the
  wave script; `inputs` joins to the served rows; a derived value is
  first-class (no consumer may exclude it for being derived -- the two
  exclusions here are about GRAIN, not derivation: a Farm-level row is not a
  plot and not a parcel).
- CLAUDE.md "Site Q": counts and names, never changes a served value.
- Script-path rule: `Uganda/_/CONTENTS.org` and the script docstrings were read
  first. The idiosyncrasy here: 2018-19 preloads an unchanged parcel's size
  (and location, tenure, soil) from 2015-16 and does not release it
  (`2018-19/Documentation/agriculture_qx.pdf` p. 3, "PRELOAD INFORMATION FOR
  COL 4 TO 9", "2=Remained the same (>> 10)"); and 2018-19's `i` is not
  2015-16's `HHID` (`GSEC1.t0_hhid` is the only link).

## §4 Design as built (commit `c9374b05d`)

- `uganda.unchanged_household_carry(served, current, read_links, read_parent)`
  appends the carried rows to the 2018-19 frame and stamps them. It is a no-op
  (no read, no `Derivation` column) when no parcel is unchanged.
- `_unchanged_carry` applies the gates and returns the 2015-16 parcel rows of
  each carrier (raw columns, `_source` = `AGSEC2A.dta` / `AGSEC2B.dta`,
  indexed `(t, i)` on the 2018-19 household) and every candidate's gate.
  Gates in order, first failure counted: `no_tracking_key`,
  `parent_has_no_parcels`, `parent_shared`, `some_parcel_changed`,
  `count_differs`, `parent_parcel_without_area`, `unchanged_parcel_has_area`.
  The first six are the round-2 design. **The seventh is mine** (a household
  whose unchanged parcel is served an area of its own would count that parcel
  twice); it refuses 0 households today and is disclosed in CONTENTS, the
  registry rule and the PR body.
- A parcel new since 2015-16 has the change question blank; it does not count
  as "held" and does not block a carry (round 2's `new = change.isna()`).
- `derive_unchanged_household_carry(inputs)` sums the 2015-16 served `Area`
  per `(t, i)` through `_served_area_acres` (the same function the parcel rows
  use, factored out of `plot_features_for_wave` in this commit).
- `inputs_unchanged_household_carry(wave)` reads the five files through
  `_uganda_cover` and refuses any wave but 2018-19.
- `2018-19/_/plot_features.py` names `../Data/GSEC1.dta` and
  `../../2015-16/Data/AGSEC2A.dta` / `AGSEC2B.dta` as string literals, so
  `Wave._input_hash` covers them (a test pins the literals). The leaf pin in
  `data_scheme.yml` moved `b00a119b...` -> `30b20ac0...`.
- Raises rather than carrying nothing: a release without the change question
  (`KeyError`), a repeated parcel key, a repeated `GSEC1.hhid` (`ValueError`).
  None fires on the real files.
- `nb_plots`: counts rows whose plot key is not `Farm-level`;
  `attrs['farm_level_excluded'] = {rows, households_lost}`. Works on the
  legacy `plot` level and on a column.
- Site Q: in `_screen_cells`, for `table == 'plot_features'` and
  `column == 'Area'` only, a `Farm-level` row's value is set to NaN before the
  cell references are built. NaN never sets a scale and is never named, so
  both tails and `implausible_quantities` / `audit_quantities` /
  `audit_near_zero` all skip it.

## §5 Measurements

All on n0168 (job 43569066), private data roots, steps named below.

**Cold builds of every Uganda table** (27), base `044fd8dfb` (step
`ug15-base`) and head `c9374b05d` (step `ug15-head`), compared with
`scripts-ugr/compare.py`:

- 26 tables frame-equal (`EQUAL`).
- `plot_features`: 42,593 -> 43,485 rows; columns + `Derivation`;
  `only_base 0`, `only_head 892`, no changed cell on common rows, no dtype
  change. By wave, only 2018-19 moves:

| wave | rows | Farm-level rows | rows with Area > 0 | Area sum (ha) |
|---|---|---|---|---|
| 2005-06 .. 2015-16, 2019-20 | unchanged | 0 | unchanged | unchanged |
| 2018-19 base | 5,799 | 0 | 1,240 | 727.30 |
| 2018-19 head | 6,691 | 892 | 2,132 | 2,008.26 |

- The carried rows: 892 households, 1,648 parcels of 2015-16, 1,280.96 ha
  (per household min 0.008, median 0.81, p90 2.62, max 121.4 ha). Gates as
  held: 37 / 134 / 3 / 115 / 739 / 1 / 0, carried 892, of 1,921 (the round-2
  waterfall, reproduced exactly; also pinned by the held test).
- `Derivation`: the key on exactly the 892 Farm-level rows, NA on every other
  row. `derivation_inputs(key, wave='2018-19')`: 1,648 rows; re-deriving joins
  all 892 households with max |diff| 0.0.
- `attrs['derivations']` on the API frame:
  `{'Uganda': {key: {'rows': 892, 'columns': ['Area'], 'in': 'plot_features'}}}`.

**Fresh-process probe** (`scripts-ugr/u15_probe.py`, steps `ug15-bprobe`,
and the probe inside `ug15-head`):

| | base | head |
|---|---|---|
| `farm_size` 2018-19 households / ha | 763 / 727.30 | 1,566 / 2,008.26 |
| `farm_size` other waves | | identical |
| `nb_plots` 2018-19 households / plots | 2,664 / 5,799 | 2,664 / 5,799 |
| `nb_plots` other waves | | identical |
| `nb_plots.attrs['farm_level_excluded']` | (absent) | 892 rows, 0 households lost |
| Site Q reports (`quantity_reports`) | 3 (upper: 7 / 1 / 3 rows in 2005-06 / 2009-10 / 2010-11) | identical |
| Farm-level rows Site Q names | 0 | 0 |
| warnings on `plot_features()` | ClusterIdentity, 4 NullRead, 3 QuantityImplausible | identical set |
| `Feature('plot_features')(['Uganda'])` rows / Farm-level | 42,593 / 0 | 43,485 / 892, same warnings |
| positive-`Area` median over all waves (scan `comparability_scale`'s statistic) | 0.4047 ha | 0.4047 ha |
| cold pickle equals warm fresh-process read | yes | yes |

farm_size: 803 households gain a farm size (1,566 - 763); the other 89
carriers already had one from parcels new since 2015-16.

**Site Q counterfactual** (step `ug15-cf`, `scripts-ugr/u15_cf.py`): on the
head frame, the predicate with the Farm-level rows relabelled so the skip
cannot see them. Upper tail 11 named either way, lower tail 0 either way, no
Farm-level row named, no parcel verdict moves. **So on today's data the Site
Q skip is a guard, not a change**: no served report moves. The synthetic
tests show where it would (a block of household totals raising a cell's p90
or p10).

**Where the gate counts land** (advisor point 2):
- 2018-19 wave parquet (`{wave}/_/plot_features.parquet`): pyarrow's
  `PANDAS_ATTRS` metadata holds `attrs['unchanged_household_carry']` with the
  full counts.
- Country parquet and `Country('Uganda').plot_features()`, cold and warm: no
  `unchanged_household_carry` attr.
- `UnchangedCarryWarning`: printed once on a cold build's stderr by the
  `make` child (`ug15-head.log`); not a Python warning in the caller, and
  absent on warm reads.
- So the counts are build-time disclosures; the API discloses the carry
  through `Derivation` and `attrs['derivations']`. Stated in CONTENTS and the
  PR body.

**Owned publication path** (advisor point 1): at head,
`_owned_wave_contract('plot_features')` returns make digest `9d96cb75...` and
the 2018-19 script pin `30b20ac0...`, equal to `sha256` of the script. Same
contract shape as base (base pin `b00a119b...` = base script). The 2018-19
leaf is admitted at both.

**Hash probe** (`scripts-ugr/hashprobe.py`; steps `ug15-hpb` base, `ug15-hph`
head, `ug15-hpc` positive control):

| | moved | by country |
|---|---|---|
| `_table_cache_hash` | 28 of 559 | Uganda 28 |
| `Wave._input_hash` | 224 of 2,345 (30 None both sides) | Uganda 224 |
| `build_transforms_fingerprint` | 0 of 45 | |
| `framework_imports_fingerprint` | 0 of 38 | |
| positive control (no-op in `food_kg_factors` at head) | 75 / 503 / 0 / 3 | Ethiopia, GhanaLSS, Uganda |

Every Uganda hash moves (the `uganda.py` edit and the re-pin), nothing else.
The `nb_plots` and `_screen_cells` edits move no hash (round 2 measured no-op
probes in both at 0 of 559 / 2,345 / 45 / 38). This is a second Uganda
re-warm on top of #2206's, or one if the two land together.

**Consumer census** (`rg plot_features|Farm-level` in `transformations.py`,
`feature.py`, `quantity_audit.py`, `country.py`, `bench/`, the other modules):

| consumer | what it does with a Farm-level `plot_features` row |
|---|---|
| `transformations.farm_size` | sums it with the plots (the point of the carry); documented in its Notes |
| `transformations.nb_plots` | leaves it out (this branch); `attrs['farm_level_excluded']` |
| `transformations.yield_kg` | already drops `Farm-level` and `unknown_plot` from `plot_features` before the join |
| `transformations.fertilizer_rate` | already drops `Farm-level` from both sides |
| `_waves_joining_nothing`, `_parcel_from_feature_plot` | run on the frames `yield_kg` already filtered |
| `transformations.crop_diversity` | does not read `plot_features` (its area basis raises `NotImplementedError`) |
| `quantity_audit` Site Q | leaves it out of every cell (this branch) |
| `Feature('plot_features')` | passes it through: `missing_level_sentinels` has no `plot_features` entry, and `plot_id` is already the canonical name |
| `bench/feature_audit/scan.py` | lists `plot_features` (lines 108, 197); `comparability_scale` takes each country's median of positive values, which does not move (0.4047 ha both sides); Site Q findings drain `quantity_reports`, unchanged |
| `_parcel_operand.check_returned_pair` | Mali / Niger / Burkina Faso EHCVM only |
| `country.py` 7890 / 7946 | Tanzania UPD and Niger only |
| `coordinates.py`, `capability.py`, `null_index_audit.py`, `diagnostics.py` | mention `plot_features` in prose or lists; do not consume rows |
| Sites B, I, C; grain audit | B: no column becomes 100% null by adding rows; I: no NaN key; C: `v` joins from `sample` on `(i, t)`; index unique, no `GrainCollapseWarning` (warning set identical) |

No test anywhere exercised `nb_plots` or `farm_size` before this branch.

## §6 Tests and mutants

`tests/test_gh2126_uganda_unchanged_carry.py`, 20 tests:
- synthetic (always run): one household per gate, the carried row and its
  dtypes, the refused counts and warning text, derive-from-inputs equals the
  served value, no unchanged parcel reads nothing and adds no column, a
  release without the change question raises, a repeated `GSEC1` household
  raises;
- static: both waves' script colmaps agree with `_PLOT_CARRY_CURRENT` /
  `_PLOT_CARRY_PARENT` (ast), the 2018-19 script's string literals include the
  five sources, the registry record resolves, `inputs` refuses other waves;
- consumers: `nb_plots` skip and attrs (and the legacy `plot` level),
  `nb_plots` without Farm-level rows is the row count, `farm_size` sums the
  Farm-level area, Site Q upper and lower tails with fixtures where including
  the Farm-level rows would flip a parcel's verdict and name a Farm-level row,
  Site Q unchanged without Farm-level rows;
- held (credential-gated): the gate waterfall, 1,648 parcels and 1,280.96 ha
  from the raw files; on `Country('Uganda').plot_features(waves=['2018-19'])`
  892 Farm-level rows, the stamp only there, `derivation_inputs` re-derives
  the served values, `nb_plots` excludes 892 rows and loses 0 households.

Also `tests/test_gh1288_uganda_seven_plot_wave_sources.py`: its synthetic
2018-19 AGSEC2A/2B gain the change column (all NaN, so no carry and no read of
`GSEC1` or 2015-16), because the carry requires the column.

Mutants (local, synthetic tier; each reverted after):

| mutant | tests failing |
|---|---|
| M1 `nb_plots` counts every row | 1 (`test_nb_plots_drops_farm_level_rows_and_says_so`) |
| M2 Site Q skip removed | 2 (both tails) |
| M3 `count_differs` gate removed | 3 |
| M4 `Derivation` stamp removed | 1 |
| M5 `unchanged_parcel_has_area` gate removed | 3 |
| M6 `parent_shared` gate removed | 4 |

Every mutant is caught.

**Suite at `c9374b05d`** (step `ug15-suite`, `-n 4 --dist=loadfile`, BLAS
pinned, a fresh private data root): 253 test files. They are round 2's two
lists (Uganda by content, and every file naming `household_characteristics`
or `roster_to_characteristics`), every test file naming `plot_features`,
`nb_plots`, `farm_size`, `quantity_audit`, `quantity_reports`,
`implausible_quantities` or `audit_near_zero`, and the new test (list:
`scripts-ugr/u15_suite.txt`). Result: **8,809 passed, 1 failed**, 161 skipped,
5 xfailed. The commits after `c9374b05d` touch only CONTENTS.org and this
ledger.

**The one failure is #2206's, not U15's.**
`tests/test_uganda_invariance.py::test_parquet_matches_baseline[var/household_roster.parquet]`
fails the same way at the base `044fd8dfb` (step `ug15-inv`: the base build's
own data root, 1 failed, 52 passed).
- What fails: the baselined roster parquet now has 5 columns, adding
  `Derivation` (string), with content hash `0bffd6a8...` against the pinned
  `a9e52fcc...`.
- Why: U14 (the 2011-12 ages of 99, `fcbbf8cf6` / `50660d694`) added the
  column and served 108 `Age` values as NA, and `tests/fixtures/uganda_baseline.json`
  was not regenerated.
- Why round 2's suites did not catch it is not established. A partial roster
  parquet, which the test skips (GH #1113), would explain it; here it
  compared in full.
- U15 changes no baselined parquet. `plot_features` has no baseline entry,
  and the other 52 entries match.
- This branch does not fix it: #2206 takes no more commits, and the fix (a
  regenerated roster entry) belongs to the PR that changed the roster. Raised
  with the coordinator.

**Resolved 2026-12-20 (coordinator's instruction).**
- The fix is one commit on #2206's branch, `3d4b6f0eb`. It re-pins only
  `var/household_roster.parquet` in `tests/fixtures/uganda_baseline.json`:
  shape [147612, 5], `Derivation` (string) added, hash `0bffd6a8...`. The other
  52 entries are byte-identical (diff: 4 lines in, 2 out).
- Where the entry came from:
  - `generate_baseline.fingerprint()` on cold builds at `044fd8dfb` itself:
    steps `ug15-base` (every table) and `ug15-rost` (roster only, a fresh
    root). The two builds agree, and each covers all eight waves.
  - A cold build at `04325397a` (step `ug15-rpre`) gives the old hash, and it
    differs only in the 108 ages and the column.
- Why round 2 missed it. The commit message has the full account; in short:
  - The test never builds. It skips an entry that is missing or partial in the
    session's data root.
  - `ugr-suite` and `ugr-suite2` compared 0 of 53 entries. `ugr2-suiteA`
    compared 8 of 53 (44 missing, 1 partial).
  - Step `ug15-skip` shows both skips at `044fd8dfb`, and the failure after a
    full build.
  - Each footer said "verification NOT PASSED" with rc 0.
- Merged into this branch as merge commit `915a1255d` (parents `2ba686260`,
  `3d4b6f0eb`). Step `ug15-merged`, at `915a1255d`, in a fresh private root:
  - Cold build of all 27 Uganda tables: 27 built, 0 failed.
  - `test_uganda_invariance`: **53 passed, 0 skipped**. Footer "COMPLETE:
    53/53 entries, 265/265 required field comparisons; verification PASSED".
  - `scripts/check_uganda_invariance.py --complete` on the same root: 53/53,
    PASSED.
  - The 14 shared U15 test files plus `test_gh2068_uganda_age_99`:
    **303 passed, 1 skipped**. The skip is `test_quantity_screen.py:699`
    (warm Tanzania 2020-21 `crop_production` absent). The earlier
    merged-tree runs (§7) also had one skip each, but they ran without `-rs`
    and their logs do not name it, so it is not known to be the same test.
- The R10 count for #2215 (step `ug15-r10c`). It goes through
  `roster_to_characteristics` itself rather than a hand-written filter.
  The 2011-12 members with an age whose raw `h2q7` is 'Left permanently'
  were dropped from the roster, and household size was compared with and
  without them:
  - At `044fd8dfb`: 1,501 such members; household size falls in 445
    households, by 798 members in all.
  - On `development` `0729410db` (step `ug15-r10d`): 1,593 members, 457
    households, 826 members.
  - The 92 extra members on `development` are U14's ages of 99 that #2206
    serves as NA.
  - On both trees, the `log HSize` that `household_characteristics` serves
    equals the direct call's.
  - The follow-up comment draft is in
    `out/drafts/issue-2215-followup-20261220.md`.

**Second merge, 2026-12-21: #2206's review fixes.** Review `8dd4720f` of
#2206 (at `044fd8dfb`) asked for F2 and F4, and the maintainer ruled F3 on
2026-12-21; the fixes are new commits on #2206's branch (`317a186ef` F2,
`5d75f0faa` F3, `25c414970` F4, `341da754e` ledger; record in that branch's
ledger, "Review round 1").
- Merged here as merge commit `6f7b3f8d7` (parents `753004c2c`,
  `341da754e`). Automatic, no conflicts: `uganda.py`, `CONTENTS.org` and
  `data_scheme.yml` merge in separate hunks.
- Step `ug16-u15m`, at `6f7b3f8d7`, in a fresh private root:
  - Cold build of all 27 Uganda tables: 27 built, 0 failed. Against the
    `915a1255d` build (`ug15-merged`): 26 frame-equal, `plot_features`
    included; `crop_production` differs only in `KgFactor` / `KgFactor_raw`
    on 20,245 rows, all 2005-06 (F3), as on #2206's branch.
  - `test_uganda_invariance`: 53 passed, 0 skipped; `--complete` checker
    53/53, PASSED.
  - Every Uganda `inputs` callable from a neutral tmp directory
    (`u15_dinp.py`), U15's own included:
    `plot_features::unchanged-household-carry` 1,648 rows; F2's
    `seed-visit-b-repeat` 467; the rest as on #2206's tip.
  - The 14 shared U15 test files, `test_gh2068`, and the review-fix files
    (`test_gh2206`, `test_gh2129`, `test_gh2152`, `test_gh1988`): **361
    passed, 1 skipped**; the skip is `test_quantity_screen.py:699` (warm
    Tanzania 2020-21 `crop_production` absent).
  - The credential-gated review-fix tests by name (`u16_named.sh`, `-v`): 59
    passed, none skipped.
- Cost: F2 and F3 edit `uganda.py` and `data_scheme.yml`, which are build
  inputs of every Uganda table. They move every Uganda hash (#2206's
  branch, probed: 28 / 224 / 0 / 0). This is the same Uganda-only re-warm
  that U15 already costs.

## §7 Merge with the other lanes

`scripts-ugr/u15_mt.sh` (fresh node clones of the mirror; `git merge-tree
--write-tree`), then `scripts-ugr/u15_mtt.sh` (a LOCAL, unpublished merge
commit in a node clone, and the overlapping tests on that tree).

merge-tree at this branch's `25cbe727c` (the last commit that touches a file
outside this ledger; step `ug15-mt3`):

| lane | head | files both sides touch (since `04325397a`) | result |
|---|---|---|---|
| `sweep/a5-sale-screen-20261220` | `e43ea2f1a` | `Uganda/_/CONTENTS.org`, `quantity_audit.py` | clean, tree `b368f05e5` |
| `sweep/input-partial-20261220` | `4a3bcecfc` | `transformations.py` | clean, tree `69a405938` |
| `sweep/framework-20261220` | `5f00a1cf1` | `data_info.yml`, `transformations.py`, `test_crop_kg_factor.py`, both `test_gh1288_uganda_*` | clean, tree `d945525d7` |
| `development` | `2508f0483` | `.coder/ledger/uganda-rulings-20261219.md` (via #2206's base) | clean, tree `2c148562c` |

The earlier runs at `c9374b05d` (steps `ug15-mt`, `ug15-mt2`) were clean too,
against a5 `e43ea2f1a`, framework `de7cdc557` and `5f00a1cf1`, and
input-partial `e45e21910`. Every commit after `25cbe727c` touches only this
ledger, which no other branch has.

Tests on the merged trees (merge of `c9374b05d` with the lane; the lanes moved
during the day, so each row names the head it merged):

| lane head merged | step | files | result |
|---|---|---|---|
| a5 `e43ea2f1a` | `ug15-mta5` | 15: the new U15 test, both `test_gh1288_uganda_*`, eight Site Q suites, `test_derivations`, the leaf-pin test, `test_crop_kg_factor`, `test_a5_sale_above_harvest` | 345 passed, 1 skipped |
| framework `5f00a1cf1` | `ug15-mtfw` | the same 14 shared files plus `test_gh1906_feature_audit_harness`, `test_gh1970_feature_audit_routing` | 441 passed, 1 skipped |
| input-partial `cff6d8509` | `ug15-mtip` | the same 14 plus `test_partial_input_plots`, `test_1696_dap_catchall_nitrogen`, `test_gh1190_selected_farm_carrier` | 413 passed, 1 skipped |

## §8 Residual issue drafts R9 and R10 (final text)

Asked by the coordinator 2026-12-20: check that both drafts are final and
write "the maintainer" for the handle. Both texts are below and in
`/global/scratch/users/ligon/tmp/sue-compute/out/drafts/uganda-R9-R10-final-20261220.md`.
They are NOT on the rulings branch (#2206 takes no more commits). Changes from
round 2: R9 now says "Ruled by the maintainer" where round 2 gave the maintainer's GitHub handle; R10 records the G11
ruling and the count it lacked. On the served 2011-12 roster joined to raw
`h2q7` by `PID`, 1,501 members with an age left permanently, and 798 of them
(445 households) pass the residence filter with a sex, so they are counted in
household size today (step `ug15-r10b`, `scripts-ugr/u15_r10b.py`). On the raw
file by `h2q8` alone the figures are 1,439 and 762: 747 with `h2q5` 1-12
months and 15 under a year old (step `ug15-r10`, `scripts-ugr/u15_r10.py`).

### R10. New issue (cross-country, tier B)

**Title:** household_characteristics: the residence filter admits departed members, and the age blank is doing the membership filter's work

**Body:**

`roster_to_characteristics` keeps a member whose months present are > 0 and
drops any member with no age. The roster questionnaires skip age for people
who have left, so the age drop has been filtering out departures.

Uganda 2011-12 (`GSEC2`):
- 1,297 blank-age people pass the residence filter (`h2q5` 1-11 months). Of
  them, `h2q7` says 1,165 left permanently and 81 are guests.
- Members WITH an age who 'Left permanently' are counted too. On the served
  `household_roster`, joined to the raw `h2q7` by `PID` (20,947 of 21,487
  members join; 415 raw rows share a `PID`), 1,501 members with an age are
  'Left permanently'. 798 of them, in 445 households, pass the residence
  filter and have a sex, so they are counted today in household size and in
  an age bracket. (On the raw file by `h2q8` alone: 1,439, of whom 762 pass.)

Nigeria (no residence column):
- W3 `s1q4` 'still a member?' is NO on exactly the 5,268 blank ages of 2015Q3.
- W3 PH `s1q4a` 'still lives in this HH?' is NO on exactly the 6,651 blank ages
  of 2016Q1.
- W2: 2,168 of 2,664 (PP) and 1,054 of 1,073 (PH, `s1q14`).

Corpus: 23,903 kept blank-age members with a sex, 17,291 of them in
count-everyone waves.

History. On 2026-12-20 (G5) the Uganda lane was asked to count an age-unknown
member in household size. It counted first and stopped, because most of those
people are not members. The maintainer then ruled (G11, 2026-12-20): fix
membership first. The age-unknown drop stays until membership is read.

Proposed:
1. Read a membership or residential-status answer where the roster has one
   (Uganda `h2q7`; Nigeria `s1q4`, `s1q4a`, `s1q14`).
2. Measure the effect in each country.
3. Then count genuinely age-unknown members in household size.

Also: 24,361 kept members with an age and no sex are dropped from every count
(Mali 2018-19: 23,059).

### R9. New issue (G5 asks for it), tier B

Tier B: silent wiring, wrong kilograms served. The rule is ruled; the corpus
measurement is not done.

**Title:** harvest_kg: reject a reported KgFactor more than 10x from the mass its unit's label states (all countries; measure first)

**Body:**

Ruled by the maintainer 2026-12-20 (G5 of
`.coder/ledger/uganda-rulings-20261219.md`, #2129). A reported crop factor
more than 10x from the mass its unit's label states is rejected, in every
country, and measured across the corpus before it lands.

Today `_screen_reported_factors` rejects only three things: a `Kg` factor far
from 1, a factor over the 250 kg ceiling, and a year-like value. `reported`
outranks `metric`, so a contradicted factor is served.

Evidence, Uganda 2009-10 Q6d. It was counted as if wired as `KgFactor`; it is
not served, and has been `KgFactor_raw` since #2129.
- Of the 8,533 positive harvests with both a positive Q6d and a stated mass,
  138 disagree by more than 10x.
- The screen rejects 92 and passes 46.
- 17 pass high: 10 `Gram` at 0.03-0.05 kg per gram, 3 `Basket (2 kg)` at
  80-100, and others.
- 29 pass low: 21 `Sack (100 kgs)` and others. 16 report 1 kg per 100 kg sack.

In Uganda's six wired waves, #1755's price screen names 45 low passing factors:
0.2-2 kg on `Plastic Basin (15 lts)` / `Tin (Debe) (20 lts)` (26 at exactly 1),
and 8-15 on `Sack (unspecified)`. Those units state a VOLUME or nothing, so
whether the rule covers them is part of the design. Under
`volume_as_mass=True` a litre label states a mass; otherwise it does not.

To do:
1. Define 'states a mass': metric labels only, or volume labels too under
   `volume_as_mass`.
2. Count, per country and wave, the reported factors more than 10x off in each
   direction, and where each row would land (`metric`, else `inferred` /
   `none`).
3. Measure served `harvest_kg` before and after.
4. The `transformations.py` edit moves the fingerprint of every country whose
   scripts import the kg ladder (Ethiopia, GhanaLSS, Uganda, via
   `framework_imports_fingerprint`).

Then wire Uganda 2009-10 Q6d as `KgFactor` and retire `KgFactor_raw`.

## §9 Draft PR body (opens after #2206 merges)

Title: Uganda 2018-19 plot_features: carry an unchanged household's 2015-16 area on a Farm-level row (#2126, U15)

Body:

Refs #2126. Implements the maintainer's ruling G11 of 2026-12-20 on U15,
option (a'): a Farm-level row, with the consumers adjusted. Built on #2206
(`sweep/uganda-rulings-20261220`) and opens after it merges.

**What changes for a user**
- Uganda 2018-19 `plot_features` gains 892 rows, one per household, keyed
  `plot_id='Farm-level'`. Each holds the total 2015-16 `Area` (1,280.96 ha
  over 1,648 parcels) of a household whose parcels all "remained the same".
  2018-19 preloads those parcels' sizes from 2015-16 and does not release
  them, so they are served with `Area` NA.
- `Area` and `AreaUnit` are the only filled columns. The unchanged parcels
  keep their own rows with `Area` NA, so the total is counted once.
- The row is a registered derivation,
  `Uganda::plot_features::unchanged-household-carry`. It carries the
  `Derivation` stamp, and `Country('Uganda').derivation_inputs(key)` returns
  the 2015-16 rows behind it.
- `transformations.farm_size`, 2018-19: 763 -> 1,566 households, 727.3 ->
  2,008.3 ha. Other waves unchanged.
- `transformations.nb_plots` leaves `Farm-level` rows out in every country,
  as `data_info.yml` already says a count of plots must. By a search of the
  country configs, only this script writes a `Farm-level` row into
  `plot_features` today; other countries' served frames were not measured. It reports them in
  `attrs['farm_level_excluded']`. Its counts are unchanged in every Uganda
  wave.
- Site Q leaves `Farm-level` rows out of the `plot_features.Area` screen in
  both tails, in every country. Measured on Uganda, this changes no report:
  the same 11 parcels are named with or without the skip.

**Which households.** A 2018-19 household carries only if all of these hold:
- `GSEC1.t0_hhid` names a 2015-16 household that has parcels.
- No other 2018-19 household names that same 2015-16 household.
- Every previously held parcel "remained the same".
- Its count of previously held parcels equals the 2015-16 parcel count.
- Every 2015-16 parcel has an area.
- No unchanged parcel is served an area of its own. This sixth condition
  (the seventh gate in the counts below and in CONTENTS) is this branch's
  addition, not the ruling's. It refuses no household today, and a reviewer
  may strike it.

Waterfall of the 1,921 households with an unchanged parcel: 37 / 134 / 3 /
115 / 739 / 1 / 0 refused, 892 carried (the design's counts, reproduced).
Against 2019-20, the carried total was within 2x for 67% of households
(rulings ledger, round 2).

**Measured** (cold builds of all 27 Uganda tables, base `044fd8dfb` against
head, private roots):
- 26 tables are frame-equal.
- In `plot_features`, only 2018-19 moves: +892 rows. The existing rows are
  unchanged, and `Derivation` is NA on all of them.
- The warning set on `plot_features()` and on
  `Feature('plot_features')(['Uganda'])` is unchanged.

**Disclosure.**
- The gate counts are written to the 2018-19 wave parquet's metadata. On a
  cold build, an `UnchangedCarryWarning` on stderr also reports them.
- They do not reach `Country('Uganda').plot_features()`. The API discloses
  the carry through `Derivation` and `attrs['derivations']` (892 rows).

**Build inputs.** The 2018-19 `plot_features` build now also reads 2018-19
`GSEC1` and 2015-16 `AGSEC2A` / `AGSEC2B`. The script names them as string
literals, so the wave hash covers them.

**Cache.**
- Every Uganda hash moves: 28 of 559 tables and 224 of 2,345 waves. No other
  country's hash moves (0 of 45 `build_transforms_fingerprint`, 0 of 38
  `framework_imports_fingerprint`).
- This is a second Uganda re-warm after #2206's.
- The `nb_plots` and Site Q edits move no hash.

**Consumers of the new row**
- `farm_size` sums it.
- `nb_plots` and Site Q skip it.
- `yield_kg` and `fertilizer_rate` already dropped `Farm-level` rows.
- `Feature` passes it through: it declares no `plot_features` sentinel.
- The feature-audit scan's `comparability_scale` median does not move.
- Full census: `.coder/ledger/sweep-uganda-u15-20261220.md` §5.

**Tests.**
- New `tests/test_gh2126_uganda_unchanged_carry.py`: 20 tests, synthetic,
  static and held. Six mutants: every one is caught.
- `tests/test_gh1288_uganda_seven_plot_wave_sources.py`: the synthetic
  2018-19 fixture gains the size-change column.
- Suite at `c9374b05d` (253 files: Uganda, roster, `plot_features` and Site Q
  tests): 8,809 passed, 1 failed, 161 skipped, 5 xfailed. The one failure,
  `test_uganda_invariance[var/household_roster.parquet]`, fails identically
  at #2206's head `044fd8dfb`. It is #2206's U14 roster change against an
  unregenerated baseline, and U15 touches no baselined parquet.
- #2206's fixture fix (`3d4b6f0eb`, the roster entry only) is merged here as
  `915a1255d`. On that merge commit, after a cold build of every Uganda table:
  `test_uganda_invariance` gives 53 passed and 0 skipped ("COMPLETE: 53/53
  ... verification PASSED"), and the U15 tests give 303 passed, 1 skipped.
- #2206's review fixes (to `341da754e`) are merged here as `6f7b3f8d7`. On
  that merge commit, after a cold build of every Uganda table, invariance
  gives 53 passed and 0 skipped, and `--complete` gives 53/53. The U15 tests
  plus the review-fix tests give 361 passed, 1 skipped. U15's `inputs`
  callable works from a neutral directory (1,648 rows).

**Merge.** `git merge-tree` against the a5 (`e43ea2f1a`), input-partial
(`4a3bcecfc`) and framework (`5f00a1cf1`) lanes is clean, and against
`development`. The overlapping tests pass on each merged tree (a5 345, framework
441, input-partial 413 passed). Ledger §7 has the trees and the test lists.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

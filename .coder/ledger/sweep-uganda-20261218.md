# Prior-Art Ledger — Uganda ISA backlog sweep, 2026-12-18 (#1987, #1988, #1989, #2122, #2142, #2149, #2151, #2103, #2092)

> Per-task ledger. Inherits `STANDING.md` (§0), `CLAUDE.md` and
> `lsms_library/data_info.yml`; cites them rather than copying.
> Base: GitHub development `af21638a8` (merge of #2154). Branch
> `sweep/uganda-20261218`, one commit per issue.

**Search tier used:** ripgrep+git floor. The gitnexus MCP server failed to
connect this session (`CONNECTION_CLOSED`); call-site sweeps are `rg`, change
scope is `git diff --stat`, per the CLAUDE.md substitution table.

## §1 Task, restated
Uganda's script-path plot tables (`crop_production`, `plot_inputs`,
`plot_labor`; all `materialize: make`, wave scripts
`Uganda/{wave}/_/{table}.py` calling builders in `Uganda/_/uganda.py`) leave
recorded answers unread or mislabelled:

- #1987: 2010-11 `CROP_COLMAPS` declares `month: None` for both visits although
  AGSEC5A/5B carry `a5aq6f` / `a5bq6f` (harvest END month, Jan..Dec labels).
- #1988: `plot_inputs_for_wave` reads seed from AGSEC4A only (season 'A'
  hard-coded); AGSEC4B (the B-visit plot-crop roster) is held in every wave.
- #1989: AGSEC4A seed-purchase Q10 (`a4aq10` / `s4aq10`, 1 Yes / 2 No) is
  wired only for 2009-10 / 2010-11; the header comment says no such question.
- #2122: 2019-20 organic / inorganic blocks carry a 1 Kg / 2 Lts unit column
  (`s3aq04a`, `s3aq14a`, `s3bq04a`, `s3bq13a`); the builder serves `u='Kg'`.
- #2142: 2019-20 family labour lives in two per-member rosters
  `Data1/Agric/AGSEC3A_1.dta` / `AGSEC3B_1.dta` (held, same release as
  `Data/Agric`); no family rows are served for that wave.
- #2149: `pd.api.types.is_categorical_dtype` (deprecated) in `_map_codes` and
  `_to_int_code`.
- #2151 / #2103 / #2092: documentation and a test deadline.
No derived table is touched; `_FOOD_DERIVED` / `_ROSTER_DERIVED` are not in
scope.

## §2 Existing machinery (this task's area)

| symbol | path:line (base) | what it does | tested? | reuse / extend / new |
|--------|------------------|--------------|---------|----------------------|
| `crop_production_for_wave` / `CROP_COLMAPS` | `uganda.py:2031` / `:2615` | reads AGSEC5A/5B per visit; `month` → `harvest_month` (1-12 mask) | `test_gh1204_*`, `test_uganda_crop_*` | reuse (config only) |
| `_require` / `CropColmapError` | `uganda.py:1957-1984` | a named-but-absent crop column raises | yes | precedent for #2122 unit guard |
| `plot_inputs_for_wave` / `INPUT_COLMAPS` | `uganda.py:2935` / `:3271` | 3A/3B fertilizer+pesticide blocks, 4A seed block, legacy de-dup reducer, #1119 crop relabel | `test_gh637_*`, `test_uganda_crop_markers.py` | extend (seed block over A and B) |
| `_missing_plot_observations` | `uganda.py:2918` | `row:<ref>:<pos>` for `unknown_plot`, else `unresolved_observation` | `test_gh637_*` | reuse for 4B |
| `_recode_yes` | `uganda.py:~2880` | 1→True, 2→False, else NA | indirect | reuse (Q10, 4B Q10) |
| `_input_seed_crop_labels` | `uganda.py:~2890` | #1119 crop labels from raw answers | `test_uganda_crop_markers.py` | reuse for 4B |
| `plot_labor_for_wave` / `LABOR_COLMAPS` | `uganda.py:4033` / `:3901` | per-source rows, known plots max-reduced | `test_uganda_plot_labor_flag.py`, `test_gh1120_*` | extend (roster input) |
| `_labor_persondays` | `uganda.py:3966` | rowtotal(missing) of one question's cells; flag==No → 0 only where positively No (#1250) | yes | reuse at member grain |
| `_labor_source_reference` | `uganda.py:3999` | sidecar-bound ref, called only when an `unknown_plot` row is eligible (lazy) | `test_gh1120_*` | not reached by roster rows (they raise instead) |
| `_format_agsec_hhid` | `uganda.py:984` | 2013-14 integer `HHID` → `H…` panel form; identity elsewhere | yes | reuse; #2103 comment cites it |
| `total_*_labor_days` | `transformations.py:7260-7331` | sum `PersonDays` to `(t, i)` | yes | downstream, measured; docstring "hired-only" goes stale (not edited: out of country scope) |
| `nitrogen_kg` | `transformations.py:7831` | `volume_as_mass=True` default counts a Litre as a kg | yes | downstream residual for #2122 |

Build-time consumers of the three tables: none (`rg` over `Uganda/_/*.py`;
`income.py` reads `earnings` / `enterprise_income`, `nutrition.py` reads
`food_quantities`). So every other Uganda table should be frame-equal to base.

## §3 Definitions & conventions in force
- `season` A/B is the VISIT (module) label, not a calendar season, in every wave:
  `Uganda/_/CONTENTS.org` "Other AGSEC5 2015-16 oddities" and the #1198 note
  ("A/B are module names, and the 2015-16 A module covers the second season of
  2014 while B covers the first season of 2015").
- `harvest_month` is the harvest END month, text carrier, optional:
  `lsms_library/data_info.yml` `crop_production` (≈ :1933-1954).
- `plot_labor` `PersonDays` for family in 2013-14 / 2015-16 is "the row-sum of
  the per-family-worker day cells of one question … NOT a cross-plot /
  cross-source aggregate": `Uganda/_/data_scheme.yml` plot_labor comment and
  the `_labor_persondays` docstring.
- Missing gate ≠ No (#1250): `_labor_persondays` docstring.
- Unknown plot keys: `_plot_key` → `unknown_plot`; `labor_obs` / `input_obs`
  carry the row coordinate (#1120 D3).
- Derived values: CLAUDE.md "Derived Values"; Uganda's registry
  `Uganda/_/derivations.yml` has no `plot_labor` / `plot_inputs` entries and
  canonical `data_info.yml` declares no `plot_labor.Derivation`.

## §4 Invariants & assumptions
- Any byte of `Uganda/_/uganda.py` or `data_scheme.yml` moves every Uganda
  table hash (`cmod=`, `cscheme=`); `CONTENTS.org` is excluded. Corpus outside
  Uganda must not move.
- `data_scheme.yml` "Independent Wave Leaves" sha256-pins the eight
  `plot_features.py` wave scripts (#1831). Editing `2013-14/_/plot_features.py`
  (#2103) requires repinning; a stale pin silently drops the wave from the
  publication path.
- The plot_inputs legacy de-dup reducer raises on distinct crop labels in one
  group (#1119); a new seed source must be run on all seven real frames.
- `test_gh1120_…::test_empty_axis_and_seven_driver_path_bindings` requires each
  wave's `_try` paths to equal its `source_refs` (keyed by the variable's last
  letter). Roster reads must not break it.
- 2019-20 roster keys are complete (0 null `hhid/parcelID/pltid`, probe
  `uga-probe2`), so no roster row reaches `_labor_source_reference`, whose
  `Uganda/{wave}/Data/` prefix check would reject a `Data1/` path.
- PR #2155 edits `CONTENTS.org` near :1246; do not touch that region.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| 2010-11 harvest end month | reuse | config only; existing 1-12 mask resolves the one code 20 to NA |
| 4B seed rows | extend | same seed block, run per visit with its own map and source ref |
| 4A/4B seed `Purchased` | reuse `_recode_yes` | Q10 is 1/2 in every wave |
| 2019-20 fertilizer `u` | reuse the existing `unit` path + `harmonize_pesticide_unit` (1 Kg, 2 Litre) | codes match; a named-but-absent unit column raises like `CropColmapError` |
| 2019-20 family `PersonDays` | reuse `_labor_persondays` at member grain, then rowtotal(missing) per plot | mirrors the 2013-14 per-worker-cell sum and the #1250 gate; nothing new invented |
| visit → crop reference period | new (small dict + accessor) | #2151 asks for a tested mapping; no existing structure holds it |

## §6 Open questions for the human
- #2142: is a sum of the 2019-20 per-member roster answers a reported quantity
  (as the 2013-14 per-worker-cell sum is documented to be) or a registered
  derivation? Registering needs a canonical `Columns: plot_labor: Derivation`
  declaration (outside `countries/Uganda/`). Implemented as the former.
- #2122: on 2019-20 rows whose USE unit is litres, the purchase quantity
  (Q7/Q17, printed in kg) sits under the same `u`. Separate purchase-unit
  provenance needs a schema column (maintainer).
- #2151: 2009-10 and 2011-12 label both visits "first season"; mapping left
  unset there.

---
### Phase 3 — verification (2026-12-18)

**Commits** (base `af21638a8`):

| issue | commits | kind |
|-------|---------|------|
| #1987 | `0990a2ec8` | 2010-11 `month: a5aq6f / a5bq6f` |
| #1988 | `e592615d6`, `073beafbf` | 4B seed rows in all seven waves; scheme note |
| #1989 | `833835d3b` | seed-A `Purchased` from Q10, 2011-12 .. 2019-20 |
| #2122 | `ad520c1cd`, `77e3c37fa` | 2019-20 fertilizer use unit; served-effect note |
| #2142 | `5d9e361de`, `e6438aded` | 2019-20 family rosters; incomplete-roster pin + served note |
| #2149 | `11bf8b495` | `isinstance(dtype, pd.CategoricalDtype)` |
| #2151 | `c5f355ff9`, `829dd392e` | visit wording; `CROP_VISIT_REFERENCE` / `crop_visit_reference`; last lookup comment + harvest-year test |
| #2103 | `c85e85b50` | 2013-14 `hh` comment; leaf sha256 repin + pin test |
| #2152 | `713ca4dc9` | dated CONTENTS correction only (2005-06 is not barren of harvests) |
| #2092 | `e9dcea91d` | child deadline 150 -> 420 s (test only) |

**Served, cold, private roots, all Uganda tables** (`uga-base-all` at
`af21638a8` vs `uga-head-all` at `c85e85b50`; later commits touch only tests
and `CONTENTS.org`):

| table | base rows | head rows | what moves |
|-------|-----------|-----------|------------|
| crop_production | 134,164 | 134,164 | `harvest_month` only, 20,295 rows, all 2010-11 (A 10,902, B 9,393 newly valid) |
| plot_inputs | 84,351 | 149,745 | +65,394 (Seed, B) rows (2009-10 11,226; 2010-11 9,875; 2011-12 9,050; 2013-14 9,141; 2015-16 9,686; 2018-19 7,063; 2019-20 9,353). Outside (Seed, B) the index is equal; `Purchased` NA -> T/F on 30,733 seed-A rows (2011-12 6,937; 2013-14 6,738; 2015-16 6,275; 2018-19 5,168; 2019-20 5,615); `u` on 94 2019-20 fertilizer rows (85 Kg -> Litre, 9 Kg -> Unknown). No other column moves |
| plot_labor | 164,823 | 177,025 | +12,202 2019-20 family rows (A 5,819 / 207,877 days; B 6,383 / 223,396 days); 2019-20 hired rows and every other wave equal |

Frame-equal (24): anthropometry, assets, cluster_features, earnings,
enterprise_income, fct, food_acquired, food_expenditures, food_prices,
food_quantities, household_characteristics, household_roster, housing, income,
individual_education, interview_date, livestock, months_food_inadequate,
nonfood_expenditures, nutrition, people_last7days, plot_features, sample,
shocks.

Downstream, 2019-20:
- `nitrogen_kg` (default `volume_as_mass=True`): 273 plots / 2,510.40 kg N ->
  269 / 2,500.20 (4 plots, 10.20 kg N, lost to blank-unit `Unknown` rows);
  under `volume_as_mass=False` 273 / 2,510.40 -> 206 / 2,407.24.
  `fertilizer_rate`: 3 plots -> 0 (all 3 joinable plots carry blank-unit Mixed
  Fertilizer).
- `total_hired_labor_days` unchanged (2,470 HH, 35,636 days);
  `total_family_labor_days` 2,477 HH, 431,273 days; `total_labor_days`
  35,636 -> 466,909. 22 family rows (332 days) belong to 3 households in no
  `sample()` wave and are served with `v` missing.
- `seed_kg` (sums a plot's seed over both visits), all waves: 1,500,485 ->
  2,668,293 kg. 2011-12 228,841 -> 340,754 (+1,694 plots); 2013-14 349,677
  -> 482,578 (+1,551); 2015-16 151,474 -> 331,869 (+2,068); 2018-19 444,418
  -> 583,464 (+2,101); 2019-20 326,076 -> 929,628 (+1,872). 2019-20's top
  plot is one visit-B sweet-potato report of "2019" sacks of 120 kg (242,280
  kg): a year typed into the quantity, served as recorded and named by Site Q.
  Without its 10 largest plots 2019-20 is 579,862 kg.

Warnings, base vs head (every other Uganda table identical):
- `plot_labor`: NEW `NullIndexKeyWarning` (level `v`, 2019-20, 22 rows).
  Under `LSMS_READ_STRICT=1` Uganda `plot_labor` now raises
  `NullIndexKeyError` (checked warm on the head build); it served at base.
  `plot_inputs` still serves under the lever.
- `crop_production`: the `NullReadWarning` for `harvest_month` now names only
  2009-10 (was 2009-10 and 2010-11).
- `plot_inputs` Site Q (`QuantityImplausibleWarning`, `Quantity`), flagged /
  rows by wave: 2009-10 1 / 14,123 -> 1 / 25,349; 2011-12 2 -> 3; 2013-14 1 ->
  1; 2015-16 2 -> 4; 2018-19 2 -> 6; 2019-20 4 -> 14. The new names are mostly
  visit-B seed rows whose quantity is a year (2017, 2018, 2019) or a large kg
  sugarcane report; visit A carries the same kind already.

**Hashes** (`hashprobe.py`, corpus-wide, `af21638a8` vs `e9dcea91d`):
`Country._table_cache_hash` 28 of 559 moved, all Uganda (every Uganda table);
`Wave._input_hash` 224 of 2,345, all Uganda (30 None both sides);
`build_transforms_fingerprint` 0 of 45; `framework_imports_fingerprint` 0 of
38. Positive control (one no-op statement in `df_data_grabber` at
`e9dcea91d`): 559 / 2,315 / 45 / 11. Re-probed at the final head
`829dd392e`: the same 28 / 224 / 0 / 0, all Uganda.

**Tests.** New: `test_gh1987_*`, `test_gh1988_*`, `test_gh1989_*`,
`test_gh2103_*`, `test_gh2122_*`, `test_gh2142_*`, `test_gh2149_*`,
`test_gh2151_*`; updated `test_gh637_uganda_plot_inputs_season.py`,
`test_gh1288_uganda_income_inputs.py`. Mutants, each caught: #1987 B month
None (3 failures); #1988 season hard-coded 'A' (9), seed-B ref key (1),
`abaq11a` (2); #1989 `s4aq13` for Q10 (4), `code != 1` (1); #2122 three mutants
(4, 1, 3); #2142 max for sum, gate ignored, sum without `min_count`, no
duplicate check (each caught), incomplete-roster count (1); #2149 two (each
caught); #2151 two visit reversals (1, 2), 2018-19 visit-A year 2016 (1);
#2103 stale pin (1). #2092 has no
meaningful mutant (a deadline). `git diff --check af21638a8...HEAD` clean.

Uganda suite (`tests/*uganda*.py`, `-n 4 --dist=loadfile`, BLAS pinned,
`LSMS_BUILD_WORKERS=1`, shared node at load ~25):
- base `af21638a8`: 1 failed (`test_gh1288_uganda_income_inputs[absent]`,
  child `TimeoutExpired` at 150 s), 1,203 passed, 69 skipped.
- `e592615d6`: 1,238 passed, 69 skipped.
- `c85e85b50`: 4 failed, all child `TimeoutExpired` (income `[absent]` and
  `[partial]` at 150 s; `test_gh1288_uganda_2015_plot_features_named_source` at
  75 s; `test_gh1288_uganda_seven_plot_wave_sources` at 125 s), 1,305 passed.
  Reruns: at `e9dcea91d` both income cases pass (131 s, 103 s); the two plot
  tests, with their child deadlines lifted to 1,200 s, pass at base (545 s,
  360 s) and at head (560 s, 420 s) side by side. Load-bound deadlines that
  predate this branch, not a regression.
- final (`77e3c37fa`): 1,309 passed, 69 skipped, 0 failed, at the stock
  deadlines (load ~27-32). The income `[absent]` case took 307.8 s, inside
  the new 420 s deadline and twice the old 150 s; the two plot-leaf tests took
  208 s and 167 s (their own child deadlines are per subprocess).
  `829dd392e` changes a comment in `uganda.py`, the #2151 test and
  `CONTENTS.org`; its tests were run locally (33 passed).
- Non-Uganda-named tests that touch Uganda's plot tables or their transforms
  (21 files: `test_gh1460_unknown_plot`, `test_feature_canonical_index`,
  `test_crop_kg_factor`, `test_863_transforms`, `test_gh868_*`,
  `test_quantity_screen`, `test_962_unit_sentinel`, `test_id_format_id_canonical`,
  `test_build_transform_hash`, `test_gh1110_*`, `test_gh1475_*`, `test_gh1696_*`,
  `test_867_nitrogen_content`, `test_ghanasps_plot_labor`, `test_label_selection`,
  `test_gh1045_parse_datetime`, `test_shipped_factors`, `test_gh1906_*`,
  `test_gh1146_*`, `test_gh866_*`, `test_coverage_matrix`): base and head both
  998 passed, 31 skipped, 1 failed. The failure is the same at both:
  `test_gh1906_feature_audit_harness::test_cli_timeout_marks_country_incomplete_and_keeps_scanning`
  reads `ITIMER_REAL` and sees pytest-timeout's own signal timer, because the
  runs passed `--timeout=3000` without `--timeout-method=thread` (CI passes
  it); with the thread method it passes.
- `0990a2ec8` once raised 4 fixture errors in `test_gh842_uganda_harvest_unit.py`
  (`_UnprovedUgandaCropWave` for 2009-10); not reproduced at any later commit.

**Decisions not taken (for the maintainer):**
1. #2142: roster plots with no row in that visit's AGSEC3A / 3B (16 in A, 13
   served in B) are served on their own keys; 3 households (22 rows, 332 days)
   are outside `sample()`, so `v` is missing. Serve (as now, the default
   pending a ruling), drop with a count, or mark? Cost of serving: a new
   `NullIndexKeyWarning`, and `LSMS_READ_STRICT=1` now raises for Uganda
   `plot_labor`. Cost of dropping: 22 rows / 332 days of reported answers (or
   29 rows if every plot absent from the plot file goes). Cost of marking: a
   canonical schema edit. Recommendation: drop the 3 out-of-sample households
   with a recorded count, keep the 7 in-sample roster-only plots.
2. #2142: register the per-member sum (and the 2013-14 / 2015-16 per-cell sum
   it mirrors) as a derivation? Needs `Columns: plot_labor: Derivation` in
   `lsms_library/data_info.yml`. Recommendation: no; both are the reported
   cells of one question. Cost of yes: one country re-warm plus the schema line.
3. #2122: purchase quantity unit on litre rows (Q7 / Q17 printed in kg); and
   whether `nitrogen_kg` / `fertilizer_rate` should default to
   `volume_as_mass=False` so litres never enter kg totals (cross-country).
4. #2151: 2009-10 visits left unmapped (labels say "first season of 2009"
   for both; the DDI says first / second season of 2010; nothing recorded
   settles the year). 2011-12 was first left unmapped too, on its "first
   season" labels; the review of PR #2170 found the held questionnaire and
   manual, and it is now mapped (see "Review of PR #2170" below). 2018-19
   AGSEC3A's "2nd season of 2016" is contradicted by the held questionnaire
   (pp. 8-9) and AGSEC5A's own harvest start years (2017 on 87% of rows), so
   the mapping follows AGSEC5; the labor files remain #2143.
5. #1988: `seed_kg` sums a plot's seed across visits, so adding visit B
   raises it 78% overall (2019-20 +185%). Whether `seed_kg` should keep a
   `season` level is a cross-country transform question.

**Not done:** #2092's profiling / setup reduction; `transformations.total_labor_days`
docstring (outside `countries/Uganda/`); 2015-16 `AGSEC3A_1` (held, not
examined); serving 2005-06 AGSEC7A / 7B (#2152).

### Before the PR (coordinator requests, 2026-12-18)
- Background work: nothing was still running. The last item was my own
  10-minute progress peek at the two cross-country runs, which no longer
  mattered (both runs had finished and are recorded above); it was stopped.
  Every node step had finished.
- Merged `refs/remotes/github/development` (`5f4dfd09b`, the #2164 merge)
  into the branch: merge `bbad73fc3`, no conflicts. (Corrected after the
  review: this first said "Senegal only". `af21638a8..5f4dfd09b` also changes
  `lsms_library/ehcvm.py`, Burkina Faso's `CONTENTS.org`, and
  `tests/test_ehcvm_7day.py`, `test_food_audit_last_purchase.py` and
  `test_gh1500_senegal_missing_food_unit.py`. None touches Uganda: the Uganda
  hashes below are unchanged by the merge.)
  `git diff 5f4dfd09b...HEAD --stat` lists only this branch's 37 files.
- Uganda hashes at `bbad73fc3` equal those at `829dd392e`:
  `_table_cache_hash` 28 of 28, `Wave._input_hash` 224 of 224
  (`ugahash.py`, node step `uga-hp-merged2`).

### Review of PR #2170 (REQUEST_CHANGES on `3e7ef6b68`), 2026-12-18
Merged `refs/remotes/github/development` (`c0eaf47da`, the #2169 merge) first:
merge `a8d4a1d6b`, no conflicts, no Uganda file touched. #2169 adds a Site Q
screen on `plot_labor.PersonDays` (GH #1960), so the warnings below are
re-measured against `c0eaf47da`, not `af21638a8`.

1. 2011-12 visits (#2151). Read the held questionnaire (pp. 12, 18, 20),
   manual (pp. 2, 22), 2018-19 questionnaire (pp. 8-9) and the 2009-10 DDI
   (pp. 103-110) with pypdf. Measured AGSEC4A / 4B planting months: of 2011
   plantings, A 7,736 of 8,165 in Jan-May (0.947), B 5,334 of 6,928 in Jul-Sep
   (0.770). 2009-10's AGSEC3-5 carry no month, year or planting-date column.
   Mapped 2011-12 (2011, 1) / (2011, 2); 2009-10 stays in
   `CROP_VISIT_UNVERIFIED` with the year conflict as its reason. Tests: the
   whole mapping pinned literally (data-free), 2011-12 added to the
   harvest-end-month check, and a planting-month check. Mutants: 2011-12
   mapped to (2011, 2) / (2012, 1) fails 2 held tests; 2018-19 moved back a
   year now fails the data-free pin.
2. A "Yes" without days (#2142). `_family_roster_days` now serves a plot
   NA when a member answers Yes (1) with no day count and no member reports
   a day count (a "No" member's 0 is not a reported day count); where another
   member does report days the plot serves their total as a lower bound. On
   the held rosters (builder, 2019-20): Yes-without-days rows A 0, B 1; plots
   with that and another member reporting days A 0, B 0; "No" with days 0;
   "Yes" with 0 days 0. Served: A (5,819 plots, 207,877 days, 160 zeros, 0
   NA), B (6,383, 223,396, 204 zeros, 1 NA, plot
   `66791e53847547b8be21995e63de09b5-2-1`). Correction after the cold build
   at `2509ecd99`: those are the builder's counts. The API serves B 6,382:
   the NA row has no `Wage` either, so `_finalize_result`'s
   `dropna(how='all')` removes it, and the plot is absent like an all-blank
   plot. The coordinator asked to "serve NA"; serving it would need a change
   outside Uganda (`country.py`) or a new column, so it is reported, not
   done. Docstring, CONTENTS and test comment corrected in a follow-up
   commit. Synthetic plots 6 (Yes + No -> NA),
   7 (Yes + 4 days -> 4) and 8 (Yes alone -> NA). Mutants: no mask (0
   served), dropping the NA plot, and ignoring other members' days each fail
   the test file. `tests/test_uganda_plot_labor_flag.py` fails locally only
   because this worktree's directory is itself named `uganda` (pytest's
   rootdir insertion makes `import uganda` find the repo package); it passes
   in the node suite.

3. Repeated plantings (#1988). Measured with `repeats.py` (scratch, on the
   served `plot_inputs` of the cold head build; planting month and year from
   the raw AGSEC4A / 4B through value labels, keyed as the builder keys them;
   kilograms from `seed_kg` of each visit-B row alone). Pairs on (wave,
   household, plot, crop), positive quantity in both visits: 7,028; same
   quantity and unit 1,883; also the same planting month and year 467 (470
   as first measured: three more match only on a shared "Don't know" month
   or year code, and none of them converts to kg; round-2 review); 184
   convert to kg, 68,357 kg (2011-12 3,137; 2013-14 8,047; 2015-16 12,261;
   2018-19 2,737; 2019-20 42,176), 5.9% of visit B's 1,167,800 kg. Cassava
   271 pairs / 33,495 kg, sugarcane 7 / 33,000; same date in 271 of 345
   identical cassava pairs, 7 of 8 sugarcane, 3 of 539 beans, 19 of 546 maize.
   Largest: 2019-20 sugarcane `e9bca1b73b4747489c36e6fbbef75df6-1-1`, 24,000 kg
   in each visit. The reviewer's 469 / 185 / 68,457 kg reconcile exactly
   (`reconcile.py`, running the reviewer's `repeats2.py` on the same build):
   469 + 1 coffee pair - 3 "Don't know" pairs = 467. A 2019-20 coffee pair
   exists on the served label but does not pair in the reviewer's raw-code
   method (no kg); the 469 counts the three "Don't know" pairs; crop counts
   differ for the same reason
   (beans 3 of 539 on the served label, 3 of 557 on the raw label), and the reviewer's (plot, quantity) kg match gives 2013-14 plot
   `H24805-04-01-1-1`'s pigeon peas the cassava's 100 kg. Rows left as
   recorded; disclosed in CONTENTS (#1988 entry) and open question 4.

4. Unit conflict in the reducer (#1988). Measured with
   `measure_f4.py` (scratch; the frame entering the reducer captured from a
   scratch copy of `uganda.py`, served frames compared with the previous
   commit's module, all seven waves from the held files): summing groups A 8
   (2011-12), B 7 (2011-12 6, 2015-16 1); unit conflicts A 0, B 1, the same
   whether or not 'Unknown' counts as a unit; mixed purchase answers B 2
   (2011-12 cassava 3103001004 6-5, maize 4083000206 2-2), A 1 (2010-11
   3183000304 1-4, no quantity). Served change: exactly one row,
   `('2011-12', '3103001004', '3103001004-6-5', 'Seed', 'Cassava', 'B')`
   Quantity 7 -> NA, u Kg, flags True / True; 149,745 rows; dtypes unchanged.
   Chose to count 'Unknown' as a unit (the coordinator's "units differ";
   no held group differs on it). Tests: conflicting units (and Kg + Unknown)
   served NA; same-unit groups still summed (50 + 10 -> 60). Mutants: no mask,
   and excluding 'Unknown', each fail.

5. Warning wording (#2142). The `NullIndexKeyWarning` and
   `null_index_reports()` give the level (`v`), the wave (2019-20) and the
   count (22 rows); neither names a household. PR body corrected. Measured
   warm in the cold builds' roots (`review3.py`): under `LSMS_READ_STRICT=1`,
   `Feature('plot_labor')(['Uganda'])` serves 164,823 rows at base
   `c0eaf47da` and 0 at the head (Uganda dropped with a warning naming the
   `NullIndexKeyError`); `Country('Uganda').plot_labor()` raises. The reviewer
   counted 177,025 rows lost; after finding 2's correction the head serves
   177,024. `null_index_audit` unchanged.

6. Tests for the review's surviving edits. Added to
   `test_gh1988_uganda_seed_visit_b.py`: both seed maps pinned literally per
   wave; visit B's columns are visit A's with the visit letter swapped (2015-16
   `abaq11a` aside); and an AST check that each wave's `plot_inputs.py` reads
   3A / 3B / 4A / 4B into `df3a` / `df3b` / `df4a` / `df4b`, passes `df4b`, and
   binds `source_refs` A / B / seed / seed_B to the same four files. Added to
   `test_gh2142_uganda_2019_family_roster.py`: the `family_rosters` dict binds A
   to `AGSEC3A_1` and B to `AGSEC3B_1` (the old check sorted the loads).
   Replayed the reviewer's edits against the data-free tests only
   (`-m "not requires_s3"`): 2009-10 and 2015-16 visit-B parcel / plot swaps,
   visit-B seed type `a4bq14`, the 2019-20 roster swap, 2013-14 `df4b` read
   from 4A (with and without its source ref), and 2018-19's `df4b=df4b`
   dropped. Each now fails at least one data-free test; the 2018-19 year shift
   fails the #2151 pin (finding 1).

7. Nits. Comments corrected: the `plot_inputs` header in `uganda.py` (grain,
   visits, seed from 4A and 4B, Q10 in every wave), the crop-stand roster
   comment ("ONE ROSTER PER VISIT"), and `Uganda/_/plot_inputs.py`'s
   docstring. The seed block now raises `CropColmapError` when its map names
   a column the roster lacks, as the 2019-20 fertilizer unit does; before it
   served the field NA. Checked first on the held files: every column of all
   14 seed maps (A and B, seven waves) is present, and the held-column test
   now covers visit A too. All seven waves build with the check, and the
   served frames equal the previous commit's apart from finding 4's row. A
   synthetic test drops `a4bq13` and expects the refusal; removing the raise
   fails it. Ledger: the first development merge was not "Senegal only"
   (corrected above). New issue drafted below.

   Draft issue -- "Uganda tests: `_UnprovedUgandaCropWave` errors for 2009-10
   when the Uganda suite runs in parallel". Body: running every
   `tests/*uganda*.py` under xdist (`--dist=loadfile`) sometimes errors at
   fixture setup in `test_uganda_crop_condition.py` and
   `test_gh842_uganda_harvest_unit.py`, all `_UnprovedUgandaCropWave` for
   `crop_production` 2009-10 ("opened Wave parquet does not prove the current
   declared harvest and roster inputs", `country.py` `_replay_wave_stamp`).
   The two files pass alone. The PR #2170 reviewer saw it in 5 of 7 parallel
   runs, at base `5f4dfd09b` as well as at the branch head (12 errors at base,
   8 at head, one cold root); this branch saw 4 once, at `0990a2ec8`. Likely
   cause, not isolated: concurrent cold builds of the same Uganda crop wave in
   one shared data root, one worker reading a wave parquet another is still
   writing or re-stamping. To check: run the two files under `-n 2` against
   one cold root, then with a private `LSMS_DATA_DIR` per worker.

**Re-verification after the review fixes** (cold, private roots, all 27
Uganda tables: `uga-r3-baseall` at `c0eaf47da` against `uga-r3-head` at
`de0ac4e4e`, the last commit touching code or tests; `b19d4676c`,
`a60de7381` and this commit change only `CONTENTS.org` and this ledger, and
`git diff --stat de0ac4e4e..HEAD -- lsms_library/` lists only `CONTENTS.org`):

| table | base rows | head rows | what moves |
|-------|-----------|-----------|------------|
| crop_production | 134,164 | 134,164 | `harvest_month` only, 20,295 rows, all 2010-11 |
| plot_inputs | 84,351 | 149,745 | +65,394 (Seed, B) rows, per wave as before; on common rows `Purchased` 30,733 and `u` 94, nothing else |
| plot_labor | 164,823 | 177,024 | +12,201 2019-20 family rows (A 5,819 / 207,877 days; B 6,382 / 223,396 days; 364 zeros); hired rows and every other wave equal |

The other 24 tables are frame-equal. Against the previous head `3e7ef6b68`:
`plot_inputs` differs in one row, the 2011-12 cassava seed row, whose
`Quantity` goes from 7 to NA (finding 4, measured in scratch on all seven
waves). `plot_labor` serves one plot fewer, the visit-B "Yes, days unknown"
plot, which was 0 and is now dropped (finding 2). `2509ecd99` and `de0ac4e4e`
build frame-equal `crop_production`, `plot_inputs`, `plot_labor` and
`plot_features`.

Downstream, 2019-20, as before: `nitrogen_kg` 273 plots / 2,510.40 kg N ->
269 / 2,500.20, or 206 / 2,407.24 under `volume_as_mass=False`;
`fertilizer_rate` 3 plots -> 0; hired days unchanged (2,470 households,
35,636 days); family 2,477 households, 431,273 days; 22 family rows (3
households) with `v` missing. `seed_kg`, all waves, 1,500,485 -> 2,668,286 kg
(2011-12 228,841 -> 340,747, +1,693 plots; 2013-14 349,677 -> 482,578;
2015-16 151,474 -> 331,869; 2018-19 444,418 -> 583,464; 2019-20 326,076 ->
929,628). The 7 kg and one plot fewer than before in 2011-12 are the cassava
row.

Warnings, base `c0eaf47da` against head. Read warm in each build's own root
with `review.py` and `review3.py`.
- `plot_labor`: NEW `NullIndexKeyWarning` (`v`, 2019-20, 22 rows). #2169's
  Site Q screen on `PersonDays` names the same 2 rows at base and head (2009-10
  hired, visit B: 18,607 and 10,014 days against a reference of 35). The 12,201
  family rows add none.
- `crop_production`: the `harvest_month` `NullReadWarning` names only 2009-10
  (was 2009-10 and 2010-11).
- `plot_inputs` Site Q, flagged by wave: 1 / 2 / 1 / 2 / 2 / 4 -> 1 / 3 / 1 /
  4 / 6 / 14 (2009-10, 2011-12, 2013-14, 2015-16, 2018-19, 2019-20). This is
  unchanged from the first measurement.
- Strict levers, base -> head:
  - `LSMS_READ_STRICT`: `plot_labor` served 164,823 -> raises
    `NullIndexKeyError`; `Feature('plot_labor')(['Uganda'])` 164,823 -> 0.
    `plot_inputs` serves at both (149,745 at head). `crop_production` raises
    `NullReadError` at both (2009-10 `harvest_month`).
  - `LSMS_QUANTITY_STRICT`: raises at both on all three tables, and
    `Feature('plot_labor')` is 0 at both. At base this comes from #2169's
    `plot_labor` screen and Site Q on the other two, so the branch adds no new
    raise.
  - `LSMS_GRAIN_STRICT`: all three serve at both.
  - `LSMS_CLUSTER_STRICT`: all three raise at both.

Hashes (`hashprobe.py`, fresh at `c0eaf47da` against `de0ac4e4e`, and against
`2509ecd99`): `Country._table_cache_hash` 28 of 559 moved, all Uganda;
`Wave._input_hash` 224 of 2,345, all Uganda (30 None on both sides);
`build_transforms_fingerprint` 0 of 45; `framework_imports_fingerprint` 0 of
38.

Uganda suite at `a60de7381` (`tests/*uganda*.py` plus
`tests/test_gh1960_plot_labor_site_q.py`; `-n 3 --dist=loadfile`, BLAS
pinned, `LSMS_BUILD_WORKERS=1`, cold private root): 1,366 passed, 69 skipped,
0 failed, 0 errors, in 734 s. `test_uganda_plot_labor_flag.py` passes there.
No `_UnprovedUgandaCropWave` error appeared in this run.
`git diff --check c0eaf47da...HEAD` is clean.

### Draft PR

**Title:** Uganda: read unread plot answers (harvest month, visit-B seed, seed purchase, 2019-20 units and family rosters) and fix visit docs

**Body:**

Uganda's script-path plot tables left several recorded answers unread. This
branch reads them, corrects the visit documentation, and fixes three small
code and test items. One commit per issue; all edits are under
`lsms_library/countries/Uganda/` plus tests.

- Resolves #1987: 2010-11 `crop_production.harvest_month` from `a5aq6f` /
  `a5bq6f` (20,295 rows gain a month; invalid codes stay missing).
- Resolves #1988: visit-B seed rows from AGSEC4B in all seven waves (+65,394
  `plot_inputs` rows, `season='B'`, own source refs and unknown-plot markers;
  2015-16's `abaq11a` spelling handled). `seed_kg`, which sums both visits
  per plot, rises from 1.50M to 2.67M kg; one 2019-20 year-for-quantity slip
  alone is 242,280 kg (named by Site Q, served as recorded), and 467
  plantings reported in both visits are counted twice (68,357 kg; question
  4). A duplicate seed group whose units conflict is no longer summed: one
  2011-12 cassava row (5 Kg + 2 bundles, served 7 Kg) is now served
  `Quantity` NA. Two merged visit-B groups mixing a "yes" and a "no" purchase
  answer are served as purchased, as before, and disclosed. The seed block
  now raises when its map names a column the roster lacks.
- Resolves #1989: seed-A `Purchased` from Q10 in 2011-12 .. 2019-20 (30,733
  rows NA -> Yes/No; skipped answers stay NA).
- Addresses #2122: 2019-20 fertilizer use unit read (85 rows Kg -> Litre, 9
  blank units Kg -> Unknown). Open: purchase-unit provenance; `nitrogen_kg`'s
  `volume_as_mass=True` default still counts a litre as a kg.
- Addresses #2142: 2019-20 family labor from the member rosters (+12,201
  `plot_labor` rows; hired unchanged). A plot whose only answer of work is a
  "Yes" without a day count is no longer served as 0 (one B plot): it is built
  NA, and the API drops it as it drops an all-blank plot, because the row then
  holds no data. Plots where one member reports days and another says "Yes"
  without them would serve a lower bound; there are none (0 A, 0 B). Open: treatment
  of roster plots absent from the plot file. 3 households outside `sample()` are served with `v`
  missing (22 rows), which adds a `NullIndexKeyWarning` and makes
  `LSMS_READ_STRICT=1` raise for Uganda `plot_labor`. Also open: derivation
  registration.
- Resolves #2149: no deprecated `is_categorical_dtype`.
- Addresses #2151: A/B documented as visits; `uganda.CROP_VISIT_REFERENCE`
  maps wave x visit to reference year and season for six of the seven crop
  waves. 2011-12 is mapped from the held questionnaire (pp. 12, 18, 20), the
  interviewer manual (pp. 2, 22) and the recorded planting months, against
  its own "first season" labels. 2009-10 stays unmapped: its labels and DDI
  disagree on the year. Tests pin the mapping literally and check it against
  the recorded harvest months, harvest start years and 2011-12's planting
  months.
- Resolves #2103: 2013-14 `hh` comment corrected; sha256 leaf pin moved; a
  test checks every pin.
- Addresses #2152: dated CONTENTS correction only (AGSEC7A / 7B hold
  household x crop harvests, unwired).
- Addresses #2092: child deadline 150 -> 420 s; profiling not done.

Measured cold in private roots against current development `c0eaf47da`: only
`crop_production`, `plot_inputs` and `plot_labor` move; 24 other Uganda
tables, including `food_*` and `nutrition`, are frame-equal. Hashes: every
Uganda table and wave-table moves (28 / 224); nothing outside Uganda;
`build_transforms_fingerprint` and `framework_imports_fingerprint` unmoved.
Budget one Uganda re-warm. The last commit touching code or tests is
`de0ac4e4e`. The commits after it change only `Uganda/_/CONTENTS.org` and the
ledger.

Warnings, against `c0eaf47da`:
- `plot_labor` gains a `NullIndexKeyWarning` for the 22 rows with `v` missing.
  #2169's Site Q screen on `PersonDays` names the same 2 2009-10 hired rows at
  base and head; the family rows add none.
- `crop_production`'s `harvest_month` `NullReadWarning` drops 2010-11.
- `plot_inputs` Site Q names 29 rows, up from 12. Most are visit-B seed
  quantities that are a year (2017 to 2019) or a large kg sugarcane report.
- Strict levers:
  - `LSMS_READ_STRICT` now raises for `plot_labor` (question 1).
  - `LSMS_QUANTITY_STRICT` already raised at base on all three tables.
  - `LSMS_GRAIN_STRICT` and `LSMS_CLUSTER_STRICT` behave as at base.

Uganda suite plus `test_gh1960`: 1,366 passed, 69 skipped, 0 failed.

Open questions for the maintainer (each is shipped as described, pending a
ruling):

1. **#2142: roster plots absent from the visit's plot file.** Served on their
   own keys: 16 in A and 13 in B. Three of these households are in no
   `sample()` wave, so their 22 rows (332 person-days) are served with `v`
   missing. A `NullIndexKeyWarning` counts them: it gives the level (`v`),
   the wave (2019-20) and the count (22), but names no household. Cost: under
   `LSMS_READ_STRICT=1`, Uganda `plot_labor` now raises `NullIndexKeyError`;
   it served at base. Under the same lever `Feature('plot_labor')(['Uganda'])`
   goes from 164,823 rows to 0, so these 22 rows remove all 177,024. Options are to serve (as now), drop with a count, or
   mark. Recommendation: drop the 3 out-of-sample households with a recorded
   count and keep the 7 in-sample roster-only plots. Dropping costs 22
   reported rows (29 if every plot absent from the plot file goes). Marking
   needs a canonical schema edit.
2. **#2142: register the 2019-20 per-member sum as a derivation?** The same
   question applies to the 2013-14 / 2015-16 per-cell sum it mirrors.
   Registering needs `Columns: plot_labor: Derivation` in
   `lsms_library/data_info.yml`. Recommendation: no, because the members are
   the reported cells of one question. Cost of yes: that schema line and one
   Uganda re-warm.
3. **#2122: units.**
   - The purchase quantities Q7 / Q17 are printed in kg but carry the row's
     use unit. On litre rows that is ambiguous: 72 of 74 litre rows with a
     purchase quantity report exactly the use quantity.
   - `nitrogen_kg` / `fertilizer_rate` default to `volume_as_mass=True`, so
     litres still enter kg totals. Under `False`, 2019-20 nitrogen goes from
     269 plots / 2,500.20 kg N to 206 / 2,407.24.
   - Recommendation: a separate purchase-unit column, and a cross-country
     decision on the default. Cost: a schema column; a default change moves
     every country's nitrogen and fertilizer-rate figures.
4. **#1988: `seed_kg` adds a plot's seed over both visits.** It rises 78%
   overall (1.50M -> 2.67M kg) and 185% in 2019-20, partly through a
   year-for-quantity slip of 242,280 kg. Some plantings are reported in both
   visits: 467 plot-crop pairs carry the same quantity, unit and planting
   date in A and B, mostly cassava (271) and sugarcane (7). The sum counts
   them twice: 68,357 kg, of which 42,176 kg is in 2019-20, and one sugarcane
   plot is 24,000 kg in each visit (48,000 summed). The review measured 469
   pairs and 68,457 kg: 469 + 1 coffee pair - 3 pairs matching only on a
   "Don't know" code = 467, and 100 kg its kilogram matching attached to a
   pigeon-pea pair (ledger, item 3). The rows
   are served as recorded. Recommendation: keep a `season` level in
   `seed_kg`; a user who still adds the two visits would double these
   plantings, so the repeat needs its own ruling. Cost: a shape change to a
   cross-country transform.
5. **#2151: the 2009-10 visits are unmapped.** The AGSEC5A and 5B labels
   both say "the first season of 2009"; the held DDI (pp. 103-110) labels 3A /
   5A "the first season of 2010" and 3B / 5B "the second season of 2010". The
   release records no harvest month, harvest year or planting date.
   - Recommendation: leave it unmapped until a document settles the year.
     Mapping it as (2010, 1) / (2010, 2) on the DDI alone is the alternative.
     Cost of leaving it: `crop_visit_reference('2009-10', ...)` raises. No
     served value depends on the mapping either way.
   - 2011-12 is now mapped (A 2011 first season, B 2011 second) from the held
     questionnaire and manual and the planting dates: 95% of visit A's 2011
     plantings are in January to May, 77% of visit B's in July to September.
     Its `.dta` labels say "first season of 2011" in 5B, as does the printed
     5B harvest question; the section headings say second.
   - 2018-19 is settled by the held questionnaire (module 3A covers the
     "second cropping season of 2017", pp. 8-9) and the AGSEC5A harvest start
     years (2017 on 87% of rows); AGSEC3A's "2016" label is the error.

Details, numbers and open questions:
`.coder/ledger/sweep-uganda-20261218.md` and the dated entries at the end of
`Uganda/_/CONTENTS.org`.

Residuals to open or narrow:
- #2122 -> narrow to: "Uganda 2019-20 fertilizer purchase quantity has no unit
  of its own; physical-input aggregates count litres as kg by default".
  Body: Q7 / Q17 are printed in kg; 72 of 74 litre rows with a purchase report
  the use quantity. Decide a purchase-unit column, and whether
  `volume_as_mass` should default to False.
- #2142 -> narrow to: "Uganda 2019-20 family roster plots absent from the
  plot file: serve, drop or mark?" Body: 16 A / 13 B served rows; 3
  households (22 rows, 332 days) in no `sample()` wave; plus derivation
  registration and the stale `total_labor_days` docstring. Also: a plot whose
  only work answer is a "Yes" without days is built NA, and
  `_finalize_result`'s `dropna(how='all')` drops it (a family row has no
  `Wage`), so the served table does not tell "worked, days unknown" from
  "nothing recorded" (1 visit-B plot); the issue asked to keep them apart.
- #2092 -> narrow to the profiling and setup reduction; note the two
  sibling plot-leaf tests (75 s and 125 s child deadlines) time out the same
  way under load.
- #2152 -> unchanged except the coverage-note correction is done.
- New issue (drafted in the ledger, item 7): "Uganda tests:
  `_UnprovedUgandaCropWave` errors for 2009-10 when the Uganda suite runs in
  parallel". The round-1 reviewer saw it at base and head. It was not seen
  in this branch's final suite run, but the round-2 reviewer saw it in both
  full runs at the PR head (4 and 12 errors), so the issue should say it
  recurs at base and head. Unverified lead from that review: a warm read
  catches the error and rebuilds (`country.py:2833` at the time), a cold read
  lets it through (`country.py:3383`).
- #2151 -> narrow to: "Uganda 2009-10 crop visits: which year do they cover?"
  Body: AGSEC5A / 5B labels say "the first season of 2009" for both visits;
  the DDI says first / second season of 2010; no month, year or planting date
  is recorded. `crop_visit_reference('2009-10', ...)` raises until a document
  settles it.
- Added after the round-2 review (follow-up PR, 2026-12-19): #1988 needs a
  residual too. Question 4 above (how `seed_kg` should treat a planting
  reported in both visits: 467 pairs, 68,357 kg counted twice, and whether to
  keep a `season` level) is answered nowhere once #1988 closes. Either narrow
  #1988 to that question or split it into a new issue, and point
  `Uganda/_/CONTENTS.org`'s "left open (#1988)" at whichever holds it.
- Deferred on purpose: `uganda.py`'s reducer comment ("That sentence was
  measured on the visit-A roster only") refers to a sentence the same PR
  deleted. `uganda.py` is hashed byte for byte into every Uganda table, so a
  comment fix re-warms all 28 tables; make it with the next Uganda code change.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

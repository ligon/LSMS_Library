# Prior-Art Ledger -- farm_participation stage 1 (GH #2211, sweep 2026-12-21)

> Per-task ledger.  Inherits `STANDING.md`, `CLAUDE.md` and the canonical
> `lsms_library/data_info.yml`; cites them rather than copying.  Design note
> and the fifteen accepted rulings: `SkunkWorks/farm_participation.org`.

**Search tier used:** ripgrep + git floor.  The GitNexus MCP server did not
connect (`CONNECTION_CLOSED`); every blast-radius sweep below is `rg` over
`lsms_library/` and `tests/`, as the CLAUDE.md substitute table says.

**Branch:** `sweep/agw-participation-note-20261221`, base `8034b77db`
(GitHub `development` when the lane started).  Note: `0d8e93b85`, rulings
`9d2926c1a`; stage 1 is `5944dceb9..` (this file's commit).  Compute: job
43588411 (n0226), private data roots, steps `agwp-b2` (first cold + warm
build), `agwp-t3` (tests, mutants, suites on a patch), `agwp-hash`,
`agwp-verify`, `agwp-renew`, `agwp-split` (pin probes), and at the final
code head `b08d6f0ee`: `agwp-final2` (cold, warm, Feature, make backend,
tests, mutants), `agwp-suite2` (config suite), `agwp-hash2` (probe).

## §1 Task, restated

Build the new cross-country table `farm_participation` (one row per
household, wave and screen question; index `(t, i, activity, reference,
instrument, visit)`, `v` joined from `sample()`), stage 1 per ruling 15:
Malawi (every wave the note covers: 2010-11, 2013-14, 2016-17, 2019-20,
2024-25, with the 2024-25 `hh_mod_a_filt` HHID -> `case_id` bridge) and
Burkina Faso and Mali 2021-22 (the 16A.00 gate; Mali built, withdrawn
pending a ruling, §6 question 10, then served on the YAML path, §6a).  Register it canonically
(`data_info.yml` Index Info, Columns with the six-state `Response` and the
union tokens, Feature Vocabulary) and in each country's `data_scheme.yml`
(`materialize: make`, one wave script per wave, no country concatenator).
Implement the spine rule (ruling 2, counts in attrs), the twice-released
rule (ruling 4, equality asserted) and the disagreement rule (ruling 6,
both rows kept, counted).

## §2 Existing machinery

| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| `get_dataframe(convert_categoricals=False, missing_codes=False)` | `local_tools.py` | raw codes as stored | reuse (every read) |
| `get_dataframe(categories_only=True)` -> `from_dta` | `local_tools.py`, ligonlibrary | value labels | reuse (`read_labels`) |
| `to_parquet` | `local_tools.py` | wave parquet into `data_root()` | reuse |
| `malawi._crop_2024_covers`, `CS_24` | `Malawi/_/malawi.py` | validated 2024-25 cover keys and the 815 refresh map | reuse |
| `burkina_faso.i`, `cross_section_i` | `Burkina_Faso/_/burkina_faso.py` | panel and `CS_` ids | reuse |
| `mali.ehcvm21_i` | `Mali/_/mali.py` | raw `EHCVM21_` id (GH #1494) | reuse: the Mali 2021-22 `mapping.py` `i` formatter binds the same function |
| `_wave_leaf_make_digest` pins | `country.py`; `Independent Wave Leaves` in `data_scheme.yml` | operational digest of a reviewed Makefile; a mismatch turns the reviewed route off | respected: no pinned Makefile edited (§6 q10) |
| `_join_v_from_sample`, `id_walk` | `country.py`, `local_tools.py` | `v` and the panel walk at read time | reuse (not baked) |
| `feature._ATTRS_CARRIERS` | `feature.py` | re-attach attrs after the concat | extend (13th carrier; 14th, after `consumption_harmonised`, since the merge with #2262, Phase 9) |
| `attach_recall` placement in `_finalize_result` | `country.py` | read-path attrs, excluded from fingerprints | mirrored |
| `lsms_library/farm_participation.py` | new | builder + read side | new: no existing reader of any screen (note, "Status") |

## §3 Definitions in force

- `Response` vocabulary and meaning: `data_info.yml` `Columns: farm_participation: Response`; module docstring of `lsms_library/farm_participation.py`.
- `activity` / `reference` / `instrument` vocabularies: `data_info.yml`, equal to `farm_participation.ACTIVITIES` / `REFERENCES` / `INSTRUMENTS` (pinned both ways by `tests/test_farm_participation.py::TestRegistration`).
- Codes map only through the file's own value labels (note section 4).

## §4 Invariants

- `v` never baked (CLAUDE.md "sample() and Cluster Identity"): the wave parquets carry `(t, i, ...)` only; served `v` NA rows: 0 in every country.
- A wave target `../<wave>/_/<t>.parquet` is what `Wave.grab_data` asks make for.  Malawi's and Burkina's generic `%.parquet: %.py <country>.py` rule builds it, so neither Makefile changes.  Mali's has no generic rule.
- **A pinned Makefile is not editable in passing.**  `_wave_leaf_make_digest` of the Malawi, Burkina and Mali Makefiles is pinned in eight places (`country.py` `_MALAWI_CLUSTER_EMPTY_MAKE_DIGEST`, `_MALI_CROP_MAKE_DIGEST`; `Independent Wave Leaves` `make:` lines, Malawi 3, Burkina 2, Mali 1).  Any executable line changes the digest and silently turns off the reviewed route; the two `country.py` constants are in every build fingerprint, so renewing either one is a corpus-wide cold re-warm.
- `countries_root()` read-only: the spine files are reviewed sources, never written by a build (`check_spine` only reads).

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| per-wave rows | new shared builder, thin wave scripts | the rules (spine, routing, copies, conflict) are the same in every country; only the variable map differs |
| non-interviewed count | reviewed `_/farm_participation_spine.json` (hashed `.json`) | attrs written in a wave parquet die at the stack (`attrs` survive only when every input agrees); a reviewed file makes a new release's change a visible diff |
| disagreements | computed at read time from the served frame | exact for any `waves=` subset |

## §6 Open questions for the maintainer (stop-questions)

1. **Malawi 2016-17's 6 blank X16 among Panel B.**  The form routes X16 to
   Panel A only; the file answers it for 1,198 of 1,204 Panel B households.
   Served `not-asked` (Routing `Panel/hh_mod_x_16.qx_type = 2`).  Options:
   (a) keep; (b) `unobserved`, because the release shows the routing was not
   followed; (c) `no-answer`.  Recommend (b): six rows, one line.
2. **The other form's questions in separate-file waves** (2016-17 on) are
   served `not-asked`, `Routing` = the file the household answered (ruling
   2: every question the wave asks).  For the 815 refreshed households of
   2024-25 this includes X05 / X06 / X09b-keyed rows although their IHS6
   copy answers X05 and X06 (equal to X14 / X15 under the panel keys, ruling
   4).  Options: (a) keep; (b) serve the IHS6 copy's answers under the
   cross-section keys too (two rows per answer); (c) drop rows for questions
   outside the household's form.  Recommend (a).
3. **Visits beyond the note.**  From the forms' PANEL VISIT 2 column:
   2016-17 X18 / X19, 2019-20 and 2024-25 X14 / X15, 2024-25 X19b are visit 2.
   [Ruling Q3 confirmed this; ruling G1 (Phase 8) later put 2024-25 at visit 1.]
   Fishing `hh_x16` in 2019-20 and 2024-25 is served visit 1 without the page
   being checked.  Confirm, or point to the page.
4. **Disagreements per `(t, activity, reference)`**, not the note's
   `(t, activity)`, and nested in `attrs['farm_participation']` instead of a
   separate `attrs['farm_participation_disagreements']`.  Per `(t, activity)`
   Malawi 2024-25 counts 95 households whose X19b (past 5 seasons) Yes
   follows their X10 No: the routing, not a disagreement.  Recommend keep.
5. **`not_interviewed` is 0 everywhere in stage 1**, because Malawi's covers
   are the interviewed-only `_filt` files (IHPS `interview_status` 1-5) and
   no EHCVM 2021-22 cover household has `s00q08` = 3.  The count reports
   released non-interviews only.  Accept, or name a source for the rest.
6. **Site R fires on a correct read.**  Malawi 2010-11's
   `Panel/Household/hh_mod_x.dta` carries the cross-section block X02-X09
   100% blank (the X01 routing), 8 of 21 columns (38%), so the ruling 4
   assertion's read warns `NullReadWarning`, and under `LSMS_READ_STRICT=1`
   the 2010-11 cold build would fail.  Options: (a) accept (strict is not on
   in CI); (b) drop the copy check for 2010-11; (c) a per-read opt-out in the
   framework.  Recommend (a) now, (c) if strict is turned on.
7. **EHCVM 2021-22 fishing.**  Burkina's panel `s18q01` is blank on all
   3,227 and its cross-section lacks the variable; Mali has no `s18_1`.  No
   rows served (ruling 11 covers livestock only).  Options: (a) none, as
   built; (b) Burkina panel rows `unobserved`.  Recommend (a).
8. **Malawi 2004-05** has no Module X (`Filters.dta`: `o01`, `r01`, `r02`,
   `t01`, `u01`); deferred to stage 2 (residual below).
9. **Derivation registry.**  Two served values are classifications rather
   than transcriptions: `Season` where the question names its season in
   words (X10 "2009/10") rather than in a variable (X02 / X04 / `hh_x04`), and
   `not-asked`, read from a released routing variable or from the form a
   household's file belongs to.  Neither is registered: each is visible in
   its own row, `Question` naming the variable whose wording or routing was
   read and `Routing` naming the variable and value (or the file) that
   certified `not-asked`, which is CLAUDE.md's "visible in the frame"
   exemption.  Options: (a) the exemption, as built; (b) register
   `Malawi::farm_participation::season-from-wording` and a framework
   `::farm_participation::not-asked-by-routing`.  Recommend (a).
10. **Mali 2021-22 is withdrawn: a ruling is needed.**  It is a named
   stage-1 deliverable, built at `d77c649fb` (2,857 Yes / 3,286 No, 6,143
   households, step `agwp-b2`, before the bridge and attrs refactors) and
   withdrawn at `b08d6f0ee`.  Mali's Makefile has no generic `%.parquet`
   rule, so a wave script needs a rule of its own, and the Makefile is
   digest-pinned.  Measured:
   - left unrenewed, the edited digests turn off the reviewed routes: 27
     config-suite failures at patch 3 (`agwp-t3`), which also carried the
     Malawi and Burkina data-root rules (their plot / crop / labour leaves
     and the Malawi cluster-empty receipt), Mali's plot leaves and crop month;
   - renewing `_MALI_CROP_MAKE_DIGEST` alone moves 562 of 562 table hashes,
     2,328 of 2,358 wave hashes and 46 of 46 build-transform fingerprints
     (steps `agwp-renew`, `agwp-split`, against `abe287e72`; so does
     `_MALAWI_CLUSTER_EMPTY_MAKE_DIGEST` alone): both constants are in every
     build fingerprint.
   So Malawi and Burkina use their stock generic rule (Makefiles back at
   base, `942553a22`).  Options for Mali:
   (a) renew `_MALI_CROP_MAKE_DIGEST` and the Mali `make:` pin with Mali's
   rule (revert `b08d6f0ee`), paying one corpus-wide cold re-warm;
   (b) first exclude the digest constants from the fingerprint (add them to
   `_build_registry._EXCLUDED_CONSTANTS`, as `_STOCK_EXPLICIT_YAML_WRAPPERS`
   is for #1742), expected (not measured) to cost the same re-warm once and
   to make every later Makefile renewal free, then (a);
   (c) bundle (a) with the next corpus-wide re-warm;
   (d) **no Makefile at all** -- serve Mali on the YAML path: a
   `farm_participation` entry in `Mali/2021-22/_/data_info.yml` declaring
   both source files (`s00_me_mli2021`, `s16a_me_mli2021`; codes read, as
   `converted_categoricals` allows) and a `farm_participation` table hook in
   the wave's `mapping.py` that separates the cover rows from the screen
   rows and calls the shared builder, as Burkina 2014's `sample` hook
   reshapes its file list.  Expected to move Mali's hashes only (the wave's
   `mapping.py` and `data_info.yml`, Mali's `data_scheme.yml`).  **Unverified**:
   not built, not probed; it departs from the note's one-script-per-wave
   design, and the hook must tell a cover row from a screen row in a
   concatenated frame.
   Recommend (d) if a YAML-path table is acceptable for this one cell,
   otherwise (c), or (b) if a re-warm is already planned.  **Rule before the
   branch merges, or keep the branch**: the Mali build lives only at
   `d77c649fb`, which a squash merge and branch delete would orphan (Mali's
   CONTENTS and this file cite it).  Whoever merges a branch that edits any
   of these three Makefiles must recompute the pins after the merge, not
   pick a side.

### §6a Rulings (maintainer, 2026-12-22, relayed by the coordinator)

The nine recommendations of Q1-Q9 accepted; Q10 option (d).  Each is
recorded where it applies: the country `CONTENTS.org` named below, and
`SkunkWorks/farm_participation.org` ("Rulings (2026-12-22)").

| Q | ruling | as built | recorded in |
|---|---|---|---|
| 1 | (b) the 6 blank X16 among Panel B are `unobserved` | Malawi 2016-17 X16 keeps `ask=route(('qx_type', [1]))` and drops `skip=route(('qx_type', [2]))`: a blank Panel B X16 is unsettled, so `unobserved`, `Routing` blank; a blank Panel A X16 stays `no-answer` (none is blank).  Served 2016-17 fishing v1: 491 Yes / 14,458 No / 6 unobserved, 0 not-asked | Malawi |
| 2 | (a) keep | unchanged | Malawi |
| 3 | visits confirmed as read | unchanged; "not verified on the page" removed | Malawi |
| 4 | keep, per `(t, activity, reference)` | unchanged | Malawi |
| 5 | accept: `not_interviewed` counts released non-interviews only | unchanged | Malawi, Burkina Faso, Mali |
| 6 | (a) accept the Site R warning on Malawi 2010-11 for now; document it, with the strict-mode failure | unchanged; the strict failure measured (Phase 4) and documented | Malawi |
| 7 | (a) no fishing rows for EHCVM 2021-22 | unchanged | Burkina Faso, Mali |
| 8 | Malawi 2004-05 deferred to stage 2; residual kept | unchanged | Malawi, residual below |
| 9 | (a) the visible-in-frame exemption, no registry entries | unchanged | Malawi |
| 10 | (d) the YAML path, no Makefile | Mali 2021-22 served from a `data_info.yml` entry and a `mapping.py` hook (Phase 4) | Mali |

Q3 is replaced for Malawi 2024-25 by ruling **G1** (2026-12-22, round 2 of
the PR review, Phase 8): the 2024 IHPS made one visit, so every 2024-25
question is visit 1.  Q3 stands for 2013-14, 2016-17 and 2019-20.  G1 also
narrows what Q2 (a) kept in 2024-25: where the two forms ask the same
question it is one question with two sources, so the other form's
`not-asked` row remains only for dimba (X05 "own or cultivate", X14
"cultivate"), 29,672 rows fewer.

---
### Phase 3 -- verification

**Build at the final code head `b08d6f0ee`** (step `agwp-final2`: cold in a
private root, warm in a fresh process, then the make backend cold in a second
private root).  Both countries' frames are equal, index and every column, to
the first cold build (`agwp-b2`, base + patch 2, before the bridge refactor
and the attrs regrouping) and to the make-backend build.

| country | households per wave | rows | `v` NA | cold / warm |
|---|---|---|---|---|
| Malawi | 2010-11 12,271; 2013-14 4,000; 2016-17 14,955; 2019-20 14,612; 2024-25 14,836 (= `sample()` per wave) | 453,074 | 0 | 129.7 s / 18.5 s |
| Burkina Faso | 2021-22 10,403 | 10,403 | 0 | 27.2 s / 1.5 s |
| Mali (withdrawn; `agwp-b2` at `d77c649fb`'s content) | 2021-22 6,143 | 6,143 | 0 | 14.1 s / 0.9 s |

(Times on 2 CPUs beside the config suite.)  `waves=['2016-17']`,
`['2024-25']` (Malawi) and `['2021-22']` (Burkina) serve that wave only.
`Feature('farm_participation')` over the two: 463,477 rows, index
`(country, t, v, i, activity, reference, instrument, visit)` unique,
`attrs['farm_participation']` carried for both, `to_parquet` round trip equal
(frame and attrs).  Warnings: Feature drops Burkina's all-NA `Routing`
before the concat (NA after it); `PopulationHeterogeneityWarning`; Malawi's
cover `categorical mapping: hh_a22 / a23 / a37 / a40` (pre-existing, in the
`agwp-b2` log too); Malawi 2010-11 `NullReadWarning` (question 6).

**Reconciliation with the note (section 1.2 table).**  Every per-question
count is reproduced; where the table serves two files under one key the sum
is the served count:

| wave, key | served | note |
|---|---|---|
| 2010-11 crops_or_land/rainy | 10,098 Yes / 2,173 No | X03 7,487 / 1,537 + Full_Sample X10 2,611 / 636 (the Panel file's 635 plus `311087030214`) |
| 2010-11 crops_or_land/dimba | 1,166 / 7,857, not-asked 3,246, no-answer 1, unobserved 1 | X05 1,166 / 7,857; X01 Yes 3,246; X01 blank 4 |
| 2010-11 livestock | 5,567 / 6,704 | X07 4,053 / 4,971 + X11 1,514 / 1,733 |
| 2010-11 fishing | 234 / 12,037 | X09 156 / 8,868 + X16 78 / 3,169 |
| 2010-11 permanent_crops/12_months; /6_months | 2,271 / 6,752; 448 / 2,799 | X06; X13 (2,798 in the Panel file, + 1) |
| 2013-14 | X10 3,061 / 939; X11 1,906 / 2,093 / 1; X16 32 / 2,001 / not-asked 1,967; X18 807 / 3,190 / 3; X19 1,451 / 2,549; X22 26 / 1,941 / not-asked 2,033 | identical |
| 2016-17 rainy; dimba (cs); livestock; fishing v1; v2 | 11,564 / 3,391; 1,076 / 11,371; 6,211 / 8,744; 491 / 14,458 / unobserved 6 (not-asked 6 before Q1, `fa835671b`); 66 / 2,442 | X03+X10; X05; X07+X11; X09+X16 (6 blank); X22 |
| 2019-20 rainy; livestock; fishing; X14; X15 | 11,137 / 3,475; 6,575 / 8,037; 470 / 14,142; 345 / 2,811 / 22; 816 / 2,362 | sums of the cross-section and panel rows |
| 2024-25 rainy; dimba (cs); permanent (cs); livestock; fishing | 11,018 / 3,818; 2,154 / 9,919; 4,243 / 7,830; 6,670 / 8,166; 413 / 14,423 | IHS6 + panel less the 815 IHS6 copies (633 / 182; 172 / 643; 317 / 498; 357 / 458; 28 / 787: each sums to 815) |
| 2024-25 X09b; X19b | 307 / 2,603 / no-answer 68 / not-asked 11,858; 95 / 557 / no-answer 26 / not-asked 14,158 (2,085 in the panel file, 12,073 cross-section form) | note's 245 blank X09b = 68 + the 177 of the 815 routed to it, served from the panel copy (169 answer X19b, 8 blank: corrected in the note at `abe287e72`) |
| Burkina 2021-22 | 6,469 Yes / 3,934 No | explicit No 2,817 + 1,117 (`e92cd6f77`) |
| Mali 2021-22 (YAML path, `agwp-m1`; equal to the withdrawn `agwp-b2`) | 2,857 / 3,286 | explicit No 3,286 |

Disagreements (ruling 6), read off `attrs` at the final head: Malawi
2016-17 fishing_or_fish_trading/12_months `cover@1|cover@2` 66 (note: 38 +
28); every other Malawi wave, Burkina and Mali `{}`.
The 815 refreshed households of 2024-25 (`cs-24-` ids, X19b at visit 2
until ruling G1, Phase 8):
39 Yes, 130 No, 8 no-answer, 638 not-asked by routing (X10 = 1: 633, X14 =
1: 5), so 177 routed = 169 + 8, as the corrected note says.

**Tests.**  `tests/test_farm_participation.py` at the final head: 55 passed
(all tiers, the data-gated counts included; 58 with Mali at `7c228383f`).
Mutants (`scripts-agwp/mutants.py`, 20, each a semantic change to the
builder or read side): 20 of 20 killed at `7c228383f` and at the final head
-- every Response state, the spine rule, the three bridge refusals, the copy
assertion, the NaN-as-code regression, the spine check, the one-period
grouping of disagreements (M16, rewritten to change the grouping rather than
break an unpack), the attrs.  Config-tier suite (`-m "not requires_s3"`,
`-n 5 --dist=loadfile`):

- at patch 3 (`agwp-t3`, with the Makefile rules): 29 failed, 21,113
  passed.  27 were the digest pins (§4, §6 q10), 1 the GH #1136 census of
  attrs carriers (fixed `6dfa6f7a3`: `farm_participation` is excused, it is
  attached only to its own table), 1 `test_no_hashed_build_input_is_untracked`
  (the patch's files were untracked in that clone; passes on committed
  trees, `agwp-renew`);
- at the final code head `b08d6f0ee` (`agwp-suite2`): 21,121 passed, 43 skipped, 5 xfailed, 0 failed (1 h 36 min);
- the tests that enrol a declared table by parametrization, collected with
  `-k farm_participation` and no marker filter at `bd9d53f5d` (15 besides
  this table's own: `test_feature::test_column_table_has_countries`,
  `test_schema_consistency` required columns for both countries, and
  `test_table_structure`'s readable / index levels / declared columns / no
  fully-null columns / no duplicate rows / feature sanity for both): 15
  passed against the warm `agwp-final2` root (cold, the structure tests
  skip for want of a cache: 3 passed, 12 skipped);
- the 35 test files that read `.coder/ledger` or `SkunkWorks` at
  `bd9d53f5d` (`-m "not requires_s3"`): 1,131 passed.

**Cache (stash-probe, `scripts-ugr/hashprobe.py`).**

| step | `_table_cache_hash` | `Wave._input_hash` | btf | fwimp |
|---|---|---|---|---|
| base `9d2926c1a` -> `5944dceb9` (data_info registration) | 0 / 559 | 0 / 2,345 | 0 / 45 | 0 / 38 |
| -> `4fefd947e` (builder + read side) | 0 / 559 | 0 / 2,345 | 0 / 45 | 0 / 38 |
| base -> final head `b08d6f0ee` | 51 / 559: Burkina 25, Malawi 26 (every table of the two) + 2 new | 231 / 2,345: Burkina 75, Malawi 156, + 9 new | 0 / 45, + 1 new | 0 / 38 |
| positive control: a no-op in `farm_participation.build` at the final head | 53 / 561: Burkina 26, Malawi 27 | 161 / 2,354: Malawi 135 (5 waves x 27), Burkina 26 -- the waves whose script imports the builder | 0 / 46 | 0 / 38 |
| (measured, not adopted) renewing `_MALI_CROP_MAKE_DIGEST` alone | 562 / 562, every country | 2,328 / 2,358 | 46 / 46 | 0 / 38 |
| (measured, not adopted) renewing `_MALAWI_CLUSTER_EMPTY_MAKE_DIGEST` alone | 562 / 562 | 2,328 / 2,358 | 46 / 46 | 0 / 38 |

So a re-warm of Malawi and Burkina Faso and nothing else; Mali is back at
base; an edit to the builder re-warms exactly the participating waves of
the two.

**Recheck behind the pins** (GNU make `-n`, `LSMS_DATA_ROOT` an empty
root, trees exported at base and at `7c228383f`): every enrolled target --
Malawi `plot_features` / `plot_labor` / `plot_inputs` / `crop_production` /
`cluster_features` in-tree and data-root per wave and `var/`, Burkina
`crop_production` / `plot_features`, Mali `crop_production` /
`plot_features` / `plot_labor` -- printed the same recipe at both; Malawi
`var/cluster_features.parquet` still has no rule.  That recheck is what a
renewal needs; it was not used, because the restored Makefiles need none.

**Merge-tree** (`git merge-tree --write-tree`, head `a262065df`, the last
commit before this file): clean against GitHub `development` `d84f5ee6d`
(fetched 2026-12-21 into a scratch clone; it was `cb79949e3` at the first
check, also clean) and against `sweep/agw-ehcvm-malawi-20261221`
`f2e8ce709`, `sweep/plot-labor-keys-20261221` `7eddbd70c`,
`sweep/crop-disposition-20261221` `988164471` and `sweep/agw-docs-20261221`
`137388b12`, each alone and chained (development, then the four in turn).
Semantic overlap checked: none of them adds an `_ATTRS_CARRIERS` entry,
edits the carrier tests, or edits a Makefile or a `make:` pin.  CONTENTS
entries sit at mid-file anchors none of them touches.

**Symbols.**
- `farm_participation.build` / `_answer` / `_routed` -- OK (§3): the six states as defined; answered rows served whatever the routing.
- `farm_participation.bridge_ids` -- OK (§2): replaces an inline check; same refusals `malawi._crop_2024_covers` applies to the cover.
- `farm_participation.attach_attrs` -- OK (§5): read path, excluded; placement mirrors `attach_recall`.
- `farm_participation._code_series` -- OK: pandas 3 infers a mapped str/None mix as `str` with NaN blanks, so `Series.map(code_str)` counted a blank as a code (the first cold build's `TypeError`); pinned by a test and mutant M14.

---
### Phase 4 -- the 2026-12-22 rulings, measured

**Mali on the YAML path (Q10 (d)).**  Step `agwp-m1`: `2f2f0e499` plus the
patch that became `55be7f522` (Mali) and `fa835671b` (Q1), cold in a
private root on n0226, then warm, then the make backend cold in a second
root.

- *The idiosyncrasy the route respects* (Mali `CONTENTS.org`, GH #1494
  entry of 2026-11-08): every 2021-22 household id is the raw `EHCVM21_`
  id, and only approved panel links map back.  The entry reads
  `i: [grappe, menage]` through the wave's own `i` formatter
  (`mali.ehcvm21_i`, the one every 2021-22 table uses); the hook does not
  walk it.  Second, the EHCVM key is `(grappe, menage)` without `vague`.
- *How the hook tells the files apart*: a constant per file, `_fp_file`
  (`_fp_cover_row` in the base `myvars`, `_fp_screen_row` as the `s16a`
  override), because under a file list a column a file lacks arrives NaN.
  The hook refuses an unplaced row, an empty file, either file's column on
  the other's rows, a blank `s00q08`, an all-blank `s16aq00` and a row of
  another wave.  No framework file changed.
- Served: 6,143 rows, 2,857 Yes / 3,286 No, 6,143 households, `v` NA 0,
  `attrs` spine 6,143 / 0 / 0, disagreements `{}`; cold 14.7 s.  **Equal to
  the withdrawn build** (`agwp-b2`, `d77c649fb`) on the index and every
  column; the wave parquet (pre-walk ids) equal to the withdrawn script's
  wave parquet on the index and every column; the make backend equal too.
- Differences from the withdrawn build, all of them: the served frame
  carries `attrs['missing_codes']` (48 tier-A cells, `GPS__Latitude` /
  `GPS__Longitude` of `s00`, a file this route reads; no value moves, since
  no tier-A or tier-B entry names `s00q08` or `s16aq00`); the wave parquet
  is written by the YAML route, with `lsms_cache_hash`,
  `lsms_missing_code_audit` and `lsms_wave_yaml_columns_v1` in its footer.
- `Feature('farm_participation')` over the three countries: 469,620 rows
  (the `agwp-b2` count), round trip equal; Feature drops the all-NA
  `Routing` of Burkina and Mali before the concat.  `waves=['2021-22']`
  serves that wave; the Wave API (`Country('Mali')['2021-22']`) serves the
  6,143 rows.  Malawi differs from `agwp-b2` on 6 rows (`Response`,
  `Routing`: Q1); Burkina is equal.

**Q6, measured** (step `agwp-q6`, same tree): under `LSMS_READ_STRICT=1` a
cold `Country('Malawi').farm_participation(waves=['2010-11'])` and an
all-wave call both raise `subprocess.CalledProcessError` (make exit 2): the
`NullReadError` on `Panel/Household/hh_mod_x.dta` (8 of 21 columns, 38%)
is raised in the `make` child, so the caller sees the make failure, and no
wave is served.  Built without the lever, then read warm under it: 73,626
rows for 2010-11 and 453,074 for all waves, no warning (Site R judges source
reads).  The warning is printed by the make child, so a caller's
`warnings.catch_warnings` does not see it on a cold build.

**Tests at the patch** (both steps): `tests/test_farm_participation.py`
69 passed (all tiers; 66 without the data-gated three); the tests that
enrol the table by parametrization (`-k farm_participation` in
`test_feature`, `test_schema_consistency`, `test_table_structure`) 22 passed
warm; every test file naming Mali plus the gh1831, gh1742, gh1237 and
gh2009 pin files and `test_api_discoverability` (183 files, `-m "not
requires_s3"`): 5,803 passed, 9 skipped, 1 xfailed, 1 failed, the failure
`test_no_hashed_build_input_is_untracked` naming the spine file the patch
left untracked in the clone (it is tracked at `55be7f522`).  Mutants
(`scripts-agwp/mutants2.py`): 29 of 29 killed, the 20 of the builder and 9
of the Mali route (markers swapped, each refusal dropped, the `s16a`
override dropped, labels converted).

**Cache (stash-probe, `scripts-ugr/hashprobe.py`, step `agwp-m1`).**

| step | `_table_cache_hash` | `Wave._input_hash` | btf | fwimp |
|---|---|---|---|---|
| `b08d6f0ee` -> Mali YAML route (`55be7f522`'s content) | 24 / 561, Mali only, + 1 new (`Mali/farm_participation`) | 96 / 2,354, Mali only, + 4 new | 0 / 46 | 0 / 38 |
| -> Q1 (`fa835671b`'s content) | 27 / 562, Malawi only | 27 / 2,358, Malawi 2016-17 only | 0 / 46 | 0 / 38 |
| positive control: a no-op in `farm_participation.build` | 78 / 562: Burkina 26, Malawi 27, Mali 25 | 186 / 2,358: Burkina 26, Malawi 135, Mali 25 | 0 / 46 | 0 / 38 |

So the YAML route moves Mali and nothing else, and the builder is in
Mali's fingerprint through its `2021-22/_/mapping.py` import, as it is in
Malawi's and Burkina's through their wave scripts.

---
### Phase 5 -- merged with GitHub development, measured on the merge

**Merge.**  GitHub `development` was `568143654` (`git ls-remote`, 2026-12-22;
it includes #2225's cache change, issue 2079: a parent-supplied stamp on
every script-path wave parquet), fetched by SHA from GitHub into this
worktree (no ref updated) and merged as `47e1f564f`, 144 commits since the
branch's base `8034b77db`, no conflicts.  The merge commit was published to
the shared mirror by running the post-commit hook (a merge runs no
post-commit hook); nothing was pushed to GitHub.

**Cold slice on the merge** (step `agwp-merge`, private root): Malawi
453,074 rows (61.8 s), Burkina Faso 10,403 (20.4 s), Mali 6,143 (14.2 s),
each equal on the index and every column to the pre-merge build
(`agwp-m1`, which carries Q1), and under the make backend too.  Warm
11.0 s / 0.9 s / 3.5 s; `waves=` subsets serve their wave;
`Feature('farm_participation')` 469,620 rows, round trip equal.  So #2225's
wave stamp changes nothing served here: the Malawi and Burkina wave
scripts write through `to_parquet`, which stamps what the parent hands it.
`tests/test_farm_participation.py` 69 passed; the `-k farm_participation`
enrolment tests 22 passed (warm).

**Unit tier on the merge** (`-m "not requires_s3"`, `-n 8
--dist=loadfile`, BLAS threads 1, `LSMS_BUILD_WORKERS=1`, output to
`out/agwp-merge/suite.txt`): 21,530 passed, 43 skipped, 4 xfailed, 0 failed
(23 min 56 s).  Before the merge, at `b08d6f0ee`: 21,121 passed, 0 failed
(Phase 3).

**Cache against development** (`scripts-ugr/hashprobe.py`, development
`568143654` against the merge `47e1f564f`):

| | `_table_cache_hash` | `Wave._input_hash` | btf | fwimp |
|---|---|---|---|---|
| development -> merge | 75 / 559: Burkina 25, Malawi 26, Mali 24 (every existing table of the three), + 3 new (`farm_participation`) | 327 / 2,345: Burkina 75, Malawi 156, Mali 96, + 13 new | 0 / 45, + 1 new (`farm_participation`) | 0 / 38 |
| positive control: a no-op in `farm_participation.build` at the merge | 78 / 562: Burkina 26, Malawi 27, Mali 25 | 186 / 2,358: Burkina 26, Malawi 135, Mali 25 | 0 / 46 | 0 / 38 |

So the PR re-warms Burkina Faso, Malawi and Mali, and nothing else.

**Two checks after the merge** (step `agwp-final3`, at `dfeb9b86a`, fresh
private roots):
- *Q6 re-measured on the merged code*: under `LSMS_READ_STRICT=1` a cold
  Malawi `farm_participation`, 2010-11 alone or all waves, still raises
  `subprocess.CalledProcessError` (make exit 2); #2225 did not change it.
- *The Mali hook's refusal reaches the caller*: with the spine file's
  `cover` edited to 6142 in the clone, a cold
  `Country('Mali').farm_participation()` (and `waves=['2021-22']`) raises
  the hook's `ValueError` with the spine message; no row is served, no
  `LegacyFallbackWarning`, no make error.  `Feature('farm_participation')`
  over Mali and Burkina drops Mali with a warning naming the same cause and
  serves Burkina's 10,403.
- The module-docstring commit `dfeb9b86a` moves 0 of 562 tables, 0 of
  2,358 waves, 0 of 46 fingerprints against the merge.

**Merge-tree against the sibling branches** (the merge `47e1f564f`, tips in
the shared mirror on 2026-12-22): clean against `sweep/agw-docs-20261221`
`137388b12`, `sweep/agw-ehcvm-malawi-20261221` `17fc3692f` and
`sweep/plot-labor-keys-20261221` `67a4f64c5` (merged into development as
#2239).  **One conflict, with `sweep/crop-disposition-20261221` `79d073d93`
(PR #2237), in `Mali/2021-22/_/mapping.py`**: both branches append a table
hook at the end of the file (theirs `crop_disposition`, ours
`farm_participation`).  The resolution keeps both blocks; a union
resolution parses, and the two share no name (`_MALI`, `_contextlib`,
`_crop_disposition`, `KEY_DISPOSITION_SOLD_KG` against `_fp`, `_FP_*`,
`_fp_cover_row`, `_fp_screen_row`).  Their `data_info.yml`,
`data_scheme.yml` and Burkina `CONTENTS.org` edits merge cleanly.  Whichever
merges second re-warms Mali once more (both move Mali's hashes).

---
### Phase 6 -- round 2: the review of PR #2267, findings F1-F5

The independent review (`41e824ea`, head `afeef9060`) reproduced every
count, hash and equality the PR claimed and re-derived `Response` from raw
on all 469,620 rows (0 differences); it returned REQUEST_CHANGES for F1.
Evidence: `/global/scratch/users/ligon/sucoder-dispatch/41e824ea42144cbb9a865df093f70789/evidence/`
(`review.md`, `logs/five.txt`, `scripts/mut.py`, `scripts/dmut.py`).  The
maintainer ruled F1 the same day.  Fixed with new commits, no rebase:

| finding | commit | what changed | evidence (cold, private roots) |
|---|---|---|---|
| F5 stale CONTENTS sentences | `e5c2c55da` | Malawi #2185 ("no Malawi table reads Module X", "not checked for blank keys"), Burkina Faso and Mali #2186 ("no table serves the gate"), the three entries' and the note's "PR #2233 ... not merged" -- each dated and amended, not deleted | IHPS 2024 Module X: 0 of 2,763 rows have a blank `y5_hhid` (2,763 distinct; step `agwp-r2`).  PR #2233 merged as `32b947f76`, which reached this branch through the merge of `568143654`, not through the original base `8034b77db` |
| F2 a failed build skipped | `732c5748c` | `test_delivered` skips only on `FileNotFoundError` | spine edits in the clone, each in a fresh root (step `agwp-r2b`): Mali cover 6143 -> 6142: `1 failed`, `ValueError: ... spine counts ... differ`; Malawi 2013-14 cover 4000 -> 3999: `1 failed`, `subprocess.CalledProcessError` (make exit 2), the child's `ValueError` the same spine message.  The review measured `1 skipped` for the Mali edit before |
| F3 routing not pinned | `732c5748c` | `DELIVERED`: each wave's whole attrs record (spine counts, households, every question's `Response` counts, disagreements), matched exactly | the pins are the review's `cold_*.txt`; the file at `a85e3e4ca` (these pins plus F4's four tests) passed cold on the reviewed scripts `afeef9060`: 73 passed (step `agwp-r2`).  The review's three Malawi script mutants, verbatim from `scripts/dmut.py`, against the final file, each cold in its own root: D1 2024-25 X09b skip dropped, D2 2010-11 X01 routes swapped, D3 the IHS6 copy of the 815 kept -- all three die on a count assertion of `test_delivered[Malawi]` (`AssertionError: ('2024-25', 'crops_or_land/past_5_seasons/cover/1')`, `('2010-11', 'crops_or_land/dimba/cover/1')`, `('2024-25', 'crops_or_land/dimba/cover/1')`), not on a crash |
| F4 four builder mutants survived | `a85e3e4ca` | four synthetic tests: `ask` needs every variable; not-asked only when every source routes past; two seasons give none; Mali s00q08 = 3 has no row (hook run on a synthetic cover, labels and spine stubbed, `check_spine` running) | 35 of 35 unit-tier mutants killed (the lane's 29 and the review's R1-R6 verbatim; step `agwp-r2b`, `out/agwp-r2b/mutants.txt`).  R1 dies on `'no-answer' == 'unobserved'`, R3 on `'not-asked' == 'unobserved'`, R4 on `test_two_seasons_give_no_season`, R6 on `check_spine`'s refusal |
| F1 visit-2 answers without a visit 2 | `0d3b481b3` | ruling (b): the three wave scripts blank the visit-2 items of `interview_status` 5 households and route them with `ask` = codes 1-4, so they are `unobserved`; `DELIVERED` re-pinned; a data-gated test of every code-5 household; Malawi CONTENTS and the note | below |

**F1, measured.**  The covers' value labels (step `agwp-f1p`): 1 / 2 "Panel
A / B - 2 Visits", 3 / 4 "Combined Visit", 5 "Panel A - Only Visit 1", 6
"Panel B - Only Visit 1", 7 / 8 refusals; the covers hold only 1-5.  Code 5:
17 (2013-14), 22 (2016-17), 22 (2019-20), all `qx_type` 1.  Module X's own
copy of `interview_status` equals the cover's on 4,000 / 4,000 and 3,178 /
3,178, and on 2,506 / 2,508 in 2016-17 (`0603-001`, `1525-001`: 1 and 3 in
Module X, 2 and 4 on the cover, `qx_type` 2), neither code 5; the scripts
read the cover's and refuse a household whose code is not 1-5.  2024-25's
panel cover has no `interview_status` (only `interviewDate`), so the rule
cannot be applied there; recorded in CONTENTS and in the residual.  [Wrong,
corrected in Phase 8: the 2024 IHPS made one visit, so there is nothing to
apply it to.]

Served, against the reviewed build (`out/agwp-merge`, step `agwp-r2b`,
`f1_cmp.txt`): Malawi 453,074 rows, same index, **exactly 144 rows differ,
in `Response` and `Code` only**, all at `visit` 2, on 17 / 22 / 22
households:

| t | item | before | after |
|---|---|---|---|
| 2013-14 | X18 dimba | 14 `no`, 3 `no-answer` | 17 `unobserved` |
| 2013-14 | X19 permanent crops | 17 `no` | 17 `unobserved` |
| 2016-17 | X18, X19, X22 | 22 `no` each | 22 `unobserved` each |
| 2019-20 | X14 dimba | 22 `no-answer` | 22 `unobserved` |
| 2019-20 | X15 permanent crops | 22 `no` | 22 `unobserved` |

2013-14's 17 X22 rows of these households stay `not-asked` (Panel A,
`HH_MOD_X_13.qx_type = 1`).  2016-17's fishing disagreements 66 -> 65 (one
code-5 household answers X16 Yes and X22 No; the file's 38 Yes-then-No
become 37 served).  Burkina Faso and Mali: equal on the index and every
column, attrs included.  Two further script mutants die on both data-gated
tests: D4 the 2016-17 withholding dropped, D5 the 2019-20 X14 routing on
`interview_status` dropped (its blanks read `no-answer`).

*Attrs.*  The ruling asked for the count in attrs "if the table already
reports per-reason counts there".  It does not: `attrs['farm_participation']`
counts `Response` per question, plus the spine and disagreement counts, and
no state is broken down by reason.  So the 144 are among the `unobserved`
there and are not counted separately; CONTENTS states the number, and the
data-gated test pins it.  A per-reason count would be a new attrs field
(`farm_participation.attach_attrs`, read-path, no hash), left for the
maintainer.

*Cache* (step `agwp-r2b`, the round-2 tree -- `afeef9060` plus the round-2
patch -- against the merge `47e1f564f`):
27 of 562 tables move, Malawi only (every Malawi table: the three wave
scripts are `binp:` inputs of every table of their wave); 81 of 2,358
waves, Malawi only; 0 of 46 `build_transforms_fingerprint`, 0 of 38
`framework_imports_fingerprint`.  The builder is unchanged, so Burkina Faso
and Mali do not move.

**Merge with GitHub development** `98a72e59d` (`git ls-remote`, 2026-12-22;
25 commits since `568143654`, including `malawi.py`, `country.py` and
`data_info.yml` edits): no conflict, merged as `32b58cb19` and published by
running the post-commit hook.  On the merge (step `agwp-merge2`):
- `tests/test_farm_participation.py`, cold in a fresh root: 74 passed, 0
  skipped (1 min 55 s).
- The `-k farm_participation` enrolment tests of `test_feature.py`,
  `test_schema_consistency.py` and `test_table_structure.py`: 22 passed on
  the root the slice below warmed (step `agwp-flake`).  Run first on the
  empty root they gave 4 passed, 18 skipped: `test_table_structure` skips a
  table with no `var/` parquet.
- Cache, development `98a72e59d` against the merge `32b58cb19`
  (`scripts-ugr/hashprobe.py`): 75 of 559 tables move (Burkina 25, Malawi
  26, Mali 24: every existing table of the three) + 3 new; 327 of 2,345
  waves (75 / 156 / 96) + 13 new; 0 of 45 `build_transforms_fingerprint` +
  1 new; 0 of 38 `framework_imports_fingerprint` -- the same footprint as
  Phase 5's.  Positive control (a no-op in `farm_participation.build` at
  the merge): 78 of 562 tables, 186 of 2,358 waves, the three countries
  only.
- Cold slice on the merge (a fresh root): Malawi 453,074 rows (64.8 s),
  Burkina Faso 10,403 (21.1 s), Mali 6,143 (12.9 s), each equal on the
  index and every column to the round-2 build before the merge
  (`out/agwp-r2b/cold_*.parquet`, step `agwp-r2b`), and under the make
  backend too; so development's 25 commits change nothing served here.
  Warm 10.8 s / 1.1 s / 3.4 s; `Feature('farm_participation')` 469,620
  rows, parquet round trip equal.
- Unit tier (`-m "not requires_s3"`, `-n 8 --dist=loadfile`, BLAS 1,
  `LSMS_BUILD_WORKERS=1`, output to `out/agwp-merge2/suite.txt`): 21,604
  passed, 43 skipped, 4 xfailed, **1 failed** (34 min 20 s).  The failure is
  `test_gh1071_private_make_recovery.py::test_real_native_owner_recovery_copy_once_literal_17_29_and_warm[owned-private-wave-Alpha]`:
  the Python child of its `make` recipe, on the test's synthetic country
  `Alpha`, aborted (`terminate called without an active exception`,
  `Aborted (core dumped)`).  The node's load at that moment was not
  measured; two other agents' steps (`agwu-mfu`, `agwu-m35`) were running
  on it when this one was launched.  Re-run alone on the merge (step `agwp-flake`): 28 passed three times, 28
  passed under `-n 8 --dist=loadfile`, and 28 passed on development
  `98a72e59d`.  The branch's edits to `country.py` and `_build_registry.py`
  are the `farm_participation` attrs call and five `_EXCLUDED_CALLABLES`
  entries, nothing the make-recovery path reads.  So it does not reproduce
  and does not touch this branch's code; a full re-run of the tier is the
  coordinator's call; the review's run of the same tier on the merge
  with `dd2ed12a0` had 21,556 passed, 0 failed.

**Merge-tree against the open PRs** (their GitHub heads, 2026-12-22): a
conflict our branch adds only with #2237 (`6b8caa711`, `Mali/2021-22/_/mapping.py`,
as before: keep both appended hooks) and #2262 (`d359bd74c`,
`sweep/agw-consumption`): `lsms_library/feature.py` and
`tests/test_feature_attrs_carriers.py`, where both append an entry to the
end of `feature._ATTRS_CARRIERS` (ours `farm_participation`, theirs
`consumption_harmonised`) -- keep both.  #2260 and #2247 conflict with
development itself, not with this branch.  Clean against #2261, #2248,
#2245, #2243, #2165.

GitNexus was unavailable (MCP `CONNECTION_CLOSED`); call sites were swept
with `rg` / `grep` and `git diff`.

### Phase 7 -- merged with development `e4b80dc3b` (PR #2237 landed)

GitHub `development` was `e4b80dc3b` (`git ls-remote`, 2026-12-22; 94
commits since `98a72e59d`, including PR #2237, `crop_disposition`, GH
#2015).  Merged as `3a06699ac`.  The commit that concluded the merge ran
the post-commit hook, so `3a06699ac` is on the shared mirror's branch; not
on GitHub.

**One conflict, `Mali/2021-22/_/mapping.py`**: both sides append a table
hook at the end of the file (#2237's `crop_disposition` with
`_contextlib`, `_crop_disposition` and `KEY_DISPOSITION_SOLD_KG`; ours
`farm_participation` with `_fp`, `_FP_*`, `_fp_cover_row`,
`_fp_screen_row`).  Resolution: both blocks whole, development's first and
ours after it, so against development this branch's change to the file is a
pure append.  No module-level name is shared; the file parses with no
duplicate definition or assignment.  The only choice was the order.  Mali's
`data_info.yml` and `data_scheme.yml`, Burkina Faso's `data_scheme.yml` and
`CONTENTS.org`, Mali's `CONTENTS.org` and `lsms_library/data_info.yml`
merged without conflict, each side's entries kept (the round-2 amendments
to the two `CONTENTS.org` included).

**Measured on the merge** (step `agwp-merge3`, private roots of 203, 68, 59
and 29 MB):
- `tests/test_farm_participation.py` cold: 74 passed.
  `tests/test_crop_disposition.py` (#2237's tests, Mali, Burkina Faso and
  Ethiopia served) in the same root: 102 passed, 0 skipped.  No
  `tests/test_gh2015*` or `test_gh2108*` file exists at `e4b80dc3b`.  The
  carriers, GH #1136 and derivations files, unit tier: 93 passed; their
  data-gated and `-k "farm_participation or crop_disposition"` tests with
  `test_schema_consistency`, `test_feature` and `test_table_structure`, on
  that root warm: 44 passed, 0 skipped.
- Frames, each side cold in its own root: Mali and Burkina Faso
  `farm_participation` at the merge equal ours (`8f15ea3ee`), and their
  `crop_disposition` equal development's (`e4b80dc3b`):
  `assert_frame_equal` on all four, attrs equal on the keys compared
  (`farm_participation`; `derivations`).  Mali 6,143 and 20,272 rows,
  Burkina Faso 10,403 and 26,412.
- Cache, development `e4b80dc3b` against the merge: 77 of 563 tables move
  (Burkina Faso 26, Malawi 26, Mali 25: every existing table of the three,
  `crop_disposition` included) + 3 new; 334 of 2,365 waves (78 / 156 / 100)
  + 13 new; 0 of 47 `build_transforms_fingerprint` + 1 new; 0 of 38
  `framework_imports_fingerprint`.  Mali: all 25 existing tables and all
  100 existing wave hashes, + `farm_participation` and its 4 waves.  So a
  root warmed on development rebuilds Mali's and Burkina Faso's
  `crop_disposition` once, to the same frame.
- Not re-run on this merge: the full unit tier (last run at `32b58cb19`).

**Merge-tree against PR #2262** (`da2566854`): conflicts in
`lsms_library/feature.py`, `tests/test_feature_attrs_carriers.py` and
`tests/test_gh1136_roster_derived_attrs.py` (each side appends a carrier
and its test entries); keep both.

### Phase 8 -- round 3: ruling G1, Malawi 2024-25 at visit 1

The second review of PR #2267 (dispatch `96759ad9`) confirmed F1-F5 fixed
and returned REQUEST_CHANGES on G1 and G2.  G2 was the conflict with
#2237, resolved in `3a06699ac` (Phase 7).  G1: 2024-25's X14, X15 and X19b
were served `visit` 2 (ruling Q3, read off the form's PANEL VISIT 2
column), but the 2024 IHPS made one visit: "in 2024, households were each
visited once" (`2024-25/Documentation/ihps_bid.pdf`, PDF p. 35, already
quoted in `Malawi/_/recall.yml`).  The reviewer also found one Module X
start and end per household in `Panel/hh_meta_24` and `interview_date`
serving 2024-25 at visit 1 only; I did not re-measure those two.  The
review counted 44,508 rows mislabelled.

**Ruling G1 (maintainer, 2026-12-22): option (a), serve 2024-25 at
`visit=1`.**  The printed column does not make a second visit.

**As built** (`b5812b3eb`, one wave script; the builder is unchanged):
- X14 (dimba 2024, "cultivate") is its own question at visit 1, beside X05
  (`crops_or_land`, "own or cultivate"): a different activity, so no key is
  shared.
- X15 joins X06 (`permanent_crops/12_months/cover/1`) and X19b joins X09b
  (`crops_or_land/past_5_seasons/cover/1`, `Retrospective` True) as the
  second source of one question each, each source keeping its own
  routing.  This is the pattern the wave's rainy, livestock and fishing
  questions already use: a household held by one file is answered there
  and is `not-asked` for nothing, so merging drops the other file's
  `not-asked` half of each pair.
- Docs: Malawi `CONTENTS.org` ("Visits." now says `visit` records the
  visit that asked and that 2024-25 had one; the F1 bullet's sentence that
  a 2024-25 household with no visit 2 "cannot be told apart" is corrected,
  since none had a visit 2; the X09b / X19b bullet; Counts; the dated
  453,074), the note (ruling 3 annotated, a G1 paragraph, the `visit` row
  of the index table, the served-visit sentence), the `visit` comment in
  `Malawi/_/data_scheme.yml` and in `lsms_library/data_info.yml`.

**Measured.**  Step `agwp-g1a` (the patch on `48ea67206`, which is
byte-identical to the committed tree: `cmp` of the diff) and step
`agwp-g1b` (at `b5812b3eb`); private roots of 24-85 MB each.
- Malawi cold: 453,074 -> **423,402** rows; 2024-25 133,524 -> **103,852**,
  every row `visit` 1 (old: 89,016 at visit 1, 44,508 at visit 2).
- **No answer lost.**  In the old 2024-25 frame exactly 29,672 index keys
  `(t, i, activity, reference, instrument)` held two rows (one at each
  visit), all in `permanent_crops/12_months` and
  `crops_or_land/past_5_seasons` (14,836 households x 2 questions); in
  each such pair exactly one row is `not-asked` for an item on the other
  form, `Routing` naming the household's own file.  Those 29,672 rows are
  the rows gone: all `not-asked`; Routing `Cross_Sectional/hh_mod_x`
  24,146 (the 12,073 cross-section households' rows of the panel items X15
  and X19b, old visit 2) and `Panel/hh_mod_x_24` 5,526 (the 2,763 panel
  households' rows of X06 and X09b, old visit 1).  Every other old 2024-25 row equals the new frame on all six
  columns once `visit` is ignored, and all 77,836 old rows that were not
  `not-asked` are in the new frame.
- The other four Malawi waves are frame-equal, attrs included.  Burkina
  Faso and Mali equal the merge `3a06699ac` (frames and attrs).  The warm
  read and `waves=['2024-25']` equal the cold frame (8.3 s warm).
  `Feature('farm_participation')` 469,620 -> **439,948** rows (Burkina Faso
  10,403, Malawi 423,402, Mali 6,143).  Disagreements: 2024-25 `{}`, as
  before.
- Make backend: Malawi under `LSMS_BUILD_BACKEND=make` equals the default
  backend (`assert_frame_equal`, both through the same parquet round trip),
  at `b5812b3eb` and at `48ea67206`.  `agwp-g1a`'s first check of this
  reported `index level [2] are different`: it compared an in-process frame
  (`v` dtype `string`) against a parquet round trip (`str`); same values.
- 2024-25 attrs: `crops/dimba/cover/1` 442 Yes / 2,321 No / 12,073
  not-asked; `permanent_crops/12_months/cover/1` 5,206 / 9,630 (X06 4,243 /
  7,830 + X15 963 / 1,800), no `not-asked`;
  `crops_or_land/past_5_seasons/cover/1` 402 / 3,160 / 94 no-answer /
  11,180 not-asked (X09b 307 / 2,603 / 68 / 9,095 + X19b 95 / 557 / 26 /
  2,085).  No `/2` key in 2024-25.
- Tests: `tests/test_farm_participation.py` cold, 74 passed (at the patch
  and at `b5812b3eb`).  `test_delivered[Malawi]` pins the new counts and
  asserts 2024-25 serves `visit` 1 only.  The enrolment tests (`-k
  farm_participation` over the carriers, #1136, schema, feature and
  table-structure files) on that root warm: 22 passed.
- Mutants, each cold in its own root, against `test_delivered[Malawi]`:
  G1a (X14 back at `visit=2`) and G1b (the round-2 question block
  restored: X14, X15, X19b at visit 2, unpaired) both fail on
  `assert {1, 2} == {1}`; D1 (X09b's skip routing dropped) and D3 (the
  IHS6 copy of the 815 kept), re-anchored on the new script, fail on the
  past-5-seasons and dimba counts.
- Cache, development `e4b80dc3b` against `b5812b3eb`: 77 of 563 tables
  (Burkina Faso 26, Malawi 26, Mali 25) + 3 new; 334 of 2,365 waves (78 /
  156 / 100) + 13 new; 0 of 47 `build_transforms_fingerprint` + 1 new; 0 of
  38 `framework_imports_fingerprint`.  Identical to Phase 7's figures: the
  G1 edit moves only Malawi hashes, which the branch already moved.
- Unit tier at `b5812b3eb` (`-m "not requires_s3" -n 8 --dist=loadfile`,
  run last, alone in its step): 21,742 passed, 43 skipped, 4 xfailed, 0
  failed (27 min 43 s).  Its session footer prints "Uganda invariance
  coverage INCOMPLETE ... verification NOT PASSED" with all 62 entries
  `deselected` by the marker; the same footer is in round 2's
  `agwp-merge2` run, and pytest exits 0.

**Not amended** (published): `0d3b481b3`'s message says the F1 rule
"cannot be applied" in 2024-25 for want of `interview_status`; under G1
there is nothing to apply it to.

### Phase 9 -- merged with development `dec18ef52` (PR #2262 landed)

GitHub `development` was `dec18ef52` (`git ls-remote`, 2026-12-22): PR
#2262 (`consumption`, GH #2212) plus #2268, #2248, #2261 and #2269, 155
commits since `e4b80dc3b`.  Merged as `2b18cb515` on top of `1cd1a417c`;
concluding the merge ran the post-commit hook, so it is on the shared
mirror's branch, not on GitHub.

**Three conflicts, the three the PR body predicted**, each resolved by
keeping both sides, development's entry first and ours after it:
- `lsms_library/feature.py`: `_ATTRS_CARRIERS` ends `...,
  "missing_codes", "consumption_harmonised", "farm_participation"`.  The
  two carriers attach disjoint keys (`consumption_harmonised`,
  `farm_participation`), each through its own module's `merge_attrs`, so
  their order changes no served frame or attrs.
- `tests/test_feature_attrs_carriers.py`: the pinned carrier list and key
  set hold both.  **Order does matter to this file**: it pins carriers by
  position, and our two assertions that auto-merged without a conflict
  (`_ATTRS_CARRIERS[12].keys == ("farm_participation",)` and the
  delegation check) still named index 12, which is now
  `consumption_harmonised`.  Moved to index 13 in the merge commit.  Every
  other test that reads a carrier (`test_consumption`,
  `test_farm_participation`, `test_gh1943`, `test_missing_codes`,
  `test_sampling`) looks it up by name.
- `tests/test_gh1136_roster_derived_attrs.py`: `NOT_CARRIED` holds both.

Everything else auto-merged (`country.py`, `data_info.yml`, the Burkina
Faso, Malawi and Mali `CONTENTS.org`, Burkina Faso's and Mali's
`data_scheme.yml`, Mali 2021-22's `data_info.yml` and `mapping.py`).
Against `dec18ef52` the branch's diff is its own 27 files.

**Measured on the merge** (step `agwp-merge4`, at `2b18cb515`, private
roots):
- `tests/test_farm_participation.py`, `test_feature_attrs_carriers.py`,
  `test_gh1136_roster_derived_attrs.py` and `test_consumption.py`, cold in
  one root: 191 passed, 0 skipped.
- `Feature('farm_participation')()`: 439,948 rows (Burkina Faso 10,403,
  Malawi 423,402, Mali 6,143), as before the merge; its attrs hold
  `farm_participation` (the three countries) and no
  `consumption_harmonised`.  `Feature('consumption')(harmonised=True)`:
  110,792 rows over nine countries; attrs hold `consumption_harmonised`
  (the nine) and no `farm_participation`.  `Feature('consumption')()`
  (336,447 rows) holds neither, as on development.
- Consumption against development, each cold in its own root:
  `Feature('consumption')()` and `(harmonised=True)` are frame-equal and
  every attrs key is equal.
- `farm_participation` for Malawi, Burkina Faso and Mali at the merge
  equals the pre-merge tree (`agwp-g1a`'s frames, the tree of
  `b5812b3eb` / `1cd1a417c`), frames and attrs, both through a parquet
  round trip (step `agwp-merge4b`; the in-process comparison in
  `agwp-merge4` reported `index level [2] are different`, the same
  `string` / `str` dtype artefact on `v` as in Phase 8).  The enrolment
  tests (`-k "farm_participation or consumption"` over
  `test_schema_consistency`, `test_feature` and `test_table_structure`)
  on the merge's warm root: 86 passed, 0 skipped.  (On the four-file
  test root the same selection skipped 54 consumption table-structure
  tests for want of a `var/consumption.parquet`: `test_consumption.py`
  writes none.)
- Cache, development `dec18ef52` against the merge: 79 of 571 tables
  (Burkina Faso 27, Malawi 26, Mali 26: every existing table of the three,
  now including Burkina Faso's and Mali's `consumption`) + 3 new; 341 of
  2,390 waves (81 / 156 / 104) + 13 new; 0 of 47
  `build_transforms_fingerprint` + 1 new; 0 of 38
  `framework_imports_fingerprint`.  So a root warmed on development
  rebuilds Burkina Faso's and Mali's `consumption` once, to the same
  frame.
- Unit tier at `2b18cb515` (`-m "not requires_s3" -n 8 --dist=loadfile`,
  run last in its step): 21,934 passed, 43 skipped, 4 xfailed, 0 failed
  (32 min 5 s); the same Uganda "coverage INCOMPLETE ... deselected=62"
  footer as in Phase 8, exit 0.

### PR body (draft, unposted)

**farm_participation, stage 1: Malawi Module X, and the 16A.00 gate of Burkina Faso and Mali 2021-22 (issue 2211)**

Adds the cross-country table `farm_participation` designed in
`SkunkWorks/farm_participation.org`: one row per household, wave and
screen question, index `(t, i, activity, reference, instrument, visit)`,
`v` joined from `sample()`.  The maintainer accepted the note's fifteen
recommendations on 2026-12-21 and ruled on the build's ten stop-questions
on 2026-12-22 (ledger `.coder/ledger/sweep-agw-participation-20261221.md`,
section 6a).

- **Registration** (`lsms_library/data_info.yml`): Index Info; Columns with
  the six-state `Response` (yes, no, not-asked, no-answer, conflict,
  unobserved) and closed `activity` / `reference` / `instrument`
  vocabularies; Feature Vocabulary.  Moves no hash.
- **Builder and read side** (`lsms_library/farm_participation.py`): the
  spine rule (every interviewed cover household, every question the wave
  asks; non-interviews counted, screen households outside the cover served
  and counted), routing-certified `not-asked`, an answer released twice
  served once with the copies asserted equal, the Malawi 2024-25 `HHID` to
  `case_id` bridge, reviewed spine counts.  `attrs['farm_participation']`
  carries per-question Response counts, the spine counts and Yes / No
  disagreements within one period, through `Feature()`.  Moves no hash.
- **Malawi** 2010-11, 2013-14, 2016-17, 2019-20, 2024-25 and **Burkina
  Faso** 2021-22 (both samples): wave scripts on each country's generic
  Makefile rule.  No Makefile is edited (they are digest-pinned).
- **Mali** 2021-22: on the YAML path (ruling Q10 (d)), a `data_info.yml`
  entry stacking the cover and `s16a`, and a `mapping.py` hook that tells
  their rows apart by a per-file marker and calls the builder.  Mali's
  Makefile and digest pins are untouched.  Equal, on the index and every
  column, to the wave-script build of `d77c649fb` (withdrawn at
  `b08d6f0ee`).
- **Served** (cold, private root): Malawi 423,402 rows over 12,271 /
  4,000 / 14,955 / 14,612 / 14,836 households (= `sample()` per wave), the
  144 visit-2 rows of its 61 `interview_status` 5 households `unobserved`
  (ruling F1), and every 2024-25 question at visit 1 (ruling G1);
  Burkina Faso 10,403 households, 6,469 Yes / 3,934 No; Mali 6,143, 2,857
  Yes / 3,286 No; every row has a `v`.  Every per-question count of the
  note's Malawi table (the release's counts; the 2013-14, 2016-17 and
  2019-20 visit-2 items served less the 144 F1 rows; 2024-25's X06 / X15
  and X09b / X19b summed, one question each) and the EHCVM
  explicit-No counts of PR #2233 are reproduced, and every frame is equal
  under the make backend.
- **Rulings applied**: Malawi 2016-17's 6 blank Panel B X16 are
  `unobserved` (Q1).  The other nine are recorded in the three countries'
  `CONTENTS.org` and the note.  F1 (2026-12-22, round 2): no visit-2 answer
  is served for a Malawi household with no visit 2 (`interview_status` 5,
  "Panel A - Only Visit 1": 17 / 22 / 22 households in 2013-14 / 2016-17 /
  2019-20); the release fills 119 No and 25 blanks for them, none Yes, and
  all 144 rows are `unobserved`.  G1 (2026-12-22, round 3): the 2024 IHPS
  made one visit ("in 2024, households were each visited once", BID p.
  35), so 2024-25's X14, X15 and X19b are visit 1, not the visit 2 the
  form's printed column suggested; X15 and X19b are the second sources of
  X06's and X09b's questions.  Under `LSMS_READ_STRICT=1` the cold Malawi
  build fails at 2010-11's Site R warning, which Q6 accepts for now (the
  warning is on a correct read: the Panel copy's cross-section block is
  blank by the X01 routing); documented in Malawi's `CONTENTS.org`.
- **Tests**: `tests/test_farm_participation.py` (74: every state, the
  bridge, copies, disagreements, attrs, registration both ways, the Mali
  hook's refusals, every count the delivered attrs record, matched exactly,
  the F1 households, and 2024-25 at visit 1 only); 35 of 35 unit mutants
  killed, and the data mutants of the Malawi scripts (five in round 2, two
  more for G1) each fail.  A failed build fails;
  only absent microdata skips.  Unit tier on the merge with development
  `dec18ef52` (`2b18cb515`): 21,934 passed, 43 skipped, 4 xfailed, 0
  failed.  (Round 2's run on the earlier merge had
  one failure, a child-process abort in the unrelated
  `test_gh1071_private_make_recovery`, which passed on every re-run.)
- **Cache** (measured at the merge `2b18cb515`): against development
  `dec18ef52`, every table of Burkina Faso, Malawi and Mali moves (79 of
  571, + 3 new; waves 341 of 2,390, + 13 new) and nothing else; 0 of 47
  build-transform and 0 of 38 framework-import fingerprints.

Addresses #2211 (stage 1 only; the issue stays open for stage 2).  It
serves the screens #2185 (the Malawi 2024-25 blank keys, bridged) and
#2186 (EHCVM 16A.00, Burkina Faso and Mali 2021-22) describe.

**What stands for stage 2** (the residual below, for the issue):
Uganda, Nigeria and Tanzania; the other EHCVM cells (every 2018-19 wave,
17.00 and 18.01 where released, CotedIvoire 2021-22's 17.00, the 2021-22
cells of Niger, Benin, Senegal, Togo, CotedIvoire and Guinea-Bissau);
Mali's 2014-15, 2017-18 and 2018-19; Malawi 2004-05 (`Filters.dta`, ruling
Q8); the 2024-25 Panel B fishing item (X18) the panel file does not hold;
and, if `LSMS_READ_STRICT` is turned on in CI, a per-read opt-out for the
Malawi 2010-11 Panel copy (Q6 option (c)).

**Round 2** (the review of this PR; new commits, no rebase):
- F5 `e5c2c55da`: stale CONTENTS sentences dated and amended (Malawi #2185
  -- 0 of 2,763 `y5_hhid` blank, counted; Burkina Faso and Mali #2186; PR
  #2233 now merged as `32b947f76`).
- F2 + F3 `732c5748c`: `test_delivered` skips only on `FileNotFoundError`
  (the review's spine edit now fails, as `ValueError` for Mali and as
  `CalledProcessError` for Malawi), and pins each wave's whole attrs record;
  the review's three Malawi script mutants die on a count.
- F4 `a85e3e4ca`: four unit tests kill the review's surviving builder
  mutants R1, R3, R4 and R6.
- F1 `0d3b481b3`: the maintainer's ruling, above; exactly 144 Malawi rows
  change, in `Response` and `Code`; Burkina Faso and Mali equal.
- Merged with development `98a72e59d` as `32b58cb19`, no conflict, and
  with `e4b80dc3b` (PR #2237 landed) as `3a06699ac`: one conflict in
  `Mali/2021-22/_/mapping.py`, both appended hooks kept.  On that merge
  this file's tests and #2237's `test_crop_disposition.py` pass cold (74,
  102), and Mali's and Burkina Faso's `farm_participation` and
  `crop_disposition` are frame-equal to each side.

**Round 3** (G1 and G2 of the second review):
- G1 `b5812b3eb`: the maintainer's ruling, above.  Malawi 2024-25 goes
  133,524 -> 103,852 rows, all at visit 1; the 29,672 rows gone are the
  other file's `not-asked` half of each merged pair, and no answer is lost
  (every answered row of the old frame is in the new).  Other waves,
  Burkina Faso and Mali frame-equal; `Feature` 439,948 rows.
- G2: resolved by the merge `3a06699ac` (round 2).
- Unit tier on `b5812b3eb`: 21,742 passed, 43 skipped, 4 xfailed, 0
  failed.
- Merged with development `dec18ef52` (PR #2262 `consumption` landed) as
  `2b18cb515`: the three predicted conflicts, both sides kept, plus one
  git did not flag (below).  On the merge the four affected test files
  pass cold (191), `Feature('farm_participation')` and
  `Feature('consumption')(harmonised=True)` each carry their own attrs
  and not the other's, consumption is frame- and attrs-equal to
  development, and the unit tier passes: 21,934 passed, 43 skipped, 4
  xfailed, 0 failed.

**Merging.**  The branch is merged with development `dec18ef52`
(`2b18cb515`); PR #2237's conflict was resolved in `3a06699ac` and PR
#2262's in `2b18cb515`.  `_ATTRS_CARRIERS` ends with
`consumption_harmonised` then `farm_participation`; the two attach
disjoint keys, so the order changes nothing served, but
`tests/test_feature_attrs_carriers.py` pins carriers by position, and the
merge moved this PR's two index assertions from 12 to 13 (they had merged
without a conflict, still naming 12).  A carrier added by another PR
before this one merges shifts that index again.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

---
### #2211 residual for stage 2 (draft, unposted)

Stage 1 (branch `sweep/agw-participation-note-20261221`) serves Malawi
2010-11 to 2024-25 and Burkina Faso and Mali 2021-22.  Left, in the order
of ruling 15:

1. **Uganda (UNPS)**: Section 19 (`h19q1`, `s19q01`), 2010-11 `AGhh` as
   `agriculture` / `cover` (ruling 8), 4A / 4B Q1 (`a4aq1`, `a4bq1`,
   `hh_crp1`, `hh_crp2`) as agriculture-module rows; the 2019-20 `Data` /
   `Data1` copies asserted equal; 2015-16 `hh_crp*` coded 0/1.
2. **Nigeria (GHS-Panel)**: PP covers and `sect11a` (W4/W5 one answer
   released twice), W1/W2 `s11aq1` / `s11aq2`, W5 `ag1a` / `ag1b__1`-`__5`
   as `Retrospective`; PH covers withheld until the PH form is read
   (ruling 7); W1 cover vs `s11aq1` disagreements (31 + 13).
3. **Tanzania (NPS)**: R2-R4 and 2019-20 agriculture-form answers, with
   `unobserved` where the form never reached a household (ruling 14);
   2014-15-EXT `ag_filters`; 2020-21 U-2 Q1 / Q3; R1 needs its form for the
   1 / 2 codes.
4. **The other EHCVM cells**: 2018-19 everywhere (16A.00 coded 0/1; a
   household with no 16A row is `unobserved`, per `e92cd6f77`), 17.00 where
   released (2018-19 only as Yes), 18.01 where released, CotedIvoire
   2021-22's 17.00, the 2021-22 cells of Niger, Benin, Senegal, Togo,
   CotedIvoire, Guinea-Bissau, and Mali's 2014-15 (EAC-I), 2017-18 and
   2018-19.  Mali 2021-22 is on the YAML path (stage 1, ruling Q10 (d)), so
   Mali's other waves can follow it without a Makefile edit.
5. **Malawi 2004-05 (IHS2)** (ruling Q8, 2026-12-22): no Module X;
   `Filters.dta` (11,252) holds `o01` rainfed farming, `r01` / `r02` the
   last dry season and dimba, `t01` tree crops, `u01` livestock.
6. Left open by stage 1's rulings: the 2024-25 Panel B fishing item (X18)
   the panel file does not hold; Site R on the Malawi 2010-11 Panel copy,
   accepted for now (Q6 (a)), with a per-read opt-out (option (c)) if
   `LSMS_READ_STRICT` is turned on in CI.
7. Left open by ruling F1 (round 2): `attrs['farm_participation']` counts
   `Response` per question, not per reason, so the 144 withheld rows are not
   counted apart there (a read-path field, no hash, if wanted).  (An earlier
   draft also listed Malawi 2024-25, whose panel cover releases no
   `interview_status`, as a wave where a household with no visit 2 "cannot
   be told apart".  That was wrong: the 2024 IHPS made one visit, so no
   household had a visit 2, and ruling G1 serves the wave at visit 1.)

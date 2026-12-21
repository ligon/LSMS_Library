# Prior-Art Ledger — sweep-nigeria-niger-20261220 (#1944, #1969, #2013, #2022, #2037, #2079 Niger half)

> Per-task ledger. Inherits `STANDING.md`; cites `CLAUDE.md`,
> `lsms_library/data_info.yml` and the two countries' `_/CONTENTS.org`.
> Branch `sweep/nigeria-niger-20261220`, base `04325397a`. Owner: Sue
> (Nigeria-Niger owner). Measurements were run cold in private data roots on
> Slurm job 43587494 (n0150.savio4), plus one run on job 43569066; scripts are in
> `/global/scratch/users/ligon/tmp/sue-compute/scripts-nigeria-niger/`, outputs
> in `.../out/nn-*`.

**Search tier used:** ripgrep + git floor. The GitNexus MCP server failed to
connect in this session, so the substitutes named in `CLAUDE.md` were used:
`rg` sweeps of each edited symbol and `git diff --stat` plus the test suite.

## §1 Task, restated

Six items for Nigeria (post-planting/post-harvest, two logical rounds per wave
folder) and Niger (ECVMA 2011-12/2014-15, EHCVM 2018-19/2021-22):

1. **#1944.** A request for only Niger's ECVMA visits of `plot_features` raised
   `CalledProcessError` in a cold root. This table is EHCVM-only, and the
   country compiler reads only the EHCVM Wave outputs. Such a request is now
   answered with the declared 0-row frame. The proof is the reviewed #1831
   physical-absence check, asked of every registered visit as Tanzania's
   old-crop answer does.
2. **#1969.** Re-running `scripts/promote_population_records.py` used to
   rewrite Niger 2021-22's record. This was resolved on development before
   the base (`4ac05ea6f`, PR #2169). It is verified here and a close comment
   is drafted below.
3. **#2013.** Niger 2014-15 `plot_labor` omitted the harvest-stage non-family
   blocks of the post-harvest questionnaire (2A.42 mutual aid and 2A.43
   hired). They are now wired, as 2011-12 wires them.
4. **#2022.** In Nigeria W4/W5, a PH household that reuses its own PP EA under
   the approved same-location rule keeps its PH zone. That zone can differ
   from the `Region` its reused cluster is served with. This item adds a
   synthetic test, a cache-gated aggregate count, the word "zone" in the
   registry assumption, and documentation. The identity rule is unchanged.
5. **#2037.** `_nigeria_w5_date_shape_owner` holds the digest of the whole
   Nigeria Makefile and was reached from the all-table orchestrator. It is now
   excluded from that closure and folded explicitly into
   `Country._table_cache_hash` for `(Nigeria, interview_date)`.
6. **#2079 (Niger half).** The direct-`Wave` caveat is recorded in Niger's
   `CONTENTS.org`. There is no code change.

## §2 Existing machinery (this task's area)

| symbol | path:line (base) | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `Country._serve_with_proven_empty_visits` | `country.py:8124` | GH #1829 entry for every ordinary table call; outside the fingerprinted orchestrator; already hosts `_nigeria_w5_nonfood_answer` | yes | extend (one call) |
| `Country._nigeria_w5_nonfood_answer` | `country.py:8054` | proven 0-row answer; `_empty_declared_frame` plus a v level, then `_finalize_result` | yes | reuse the shape |
| `Country._owned_mixed_wave_absences` | `country.py:7942` | #1831 proof that ECVMA visits are reviewed physical absences (registry, digests, YAML, scripts, stages, backend, no-cache, Make flags) | `test_gh1831_niger_mixed_ecvma_guard.py` | reuse unchanged; asked of `self.waves` |
| `Country._owns_tanzania_old_crop_answer` | `country.py:8000` | Tanzania's old-crop answer: asks the verifier about every visit, then answers | `test_gh1831_tanzania_old_crop_answer.py` | reuse the proof shape |
| `_empty_declared_frame` | `country.py:2001` | typed 0-row frame with `_CONSTRUCTED_EMPTY_ATTR` | yes | reuse |
| `Niger/2011-12/_/plot_labor.py` | whole file | reads PH 35+43 hired and 34+42 other | yes (Niger tests) | the pattern for #2013 |
| `niger._coerce_days` / `_coerce_wage` / `_finish_plot_labor` | `Niger/_/niger.py:1729-1860` | sentinels 99/999 and 999999, then sum within `(t, i, plot_id, source)` | yes | reuse unchanged (`niger.py` not edited) |
| `derive_ph_same_location_v`, `round_covers`, `cluster_features_for_wave` | `Nigeria/_/nigeria.py:337-590` | approved PH identity rule; PH covers; household-grain cluster frame | `test_gh1120_nigeria_same_location.py` | test only |
| `_collapse_to_cluster_grain` | `country.py:14671` | Site 2 audit and most-complete-row selection | yes | used in the #2022 test |
| `explicit_build_dependency_fingerprint` | `_build_registry.py:739` | hashes an excluded root for its own key | yes | reuse (#2037) |
| `_nigeria_prepared_date_reports` exclusion and fold | `_build_registry.py:449`, `country.py:6329` | the same pattern for the Nigeria date collector | `test_gh1045_parse_datetime.py` | the pattern for #2037 |

## §3 Definitions & conventions in force

- Nigeria PP/PH: `t` is the round, never the folder; any key change must be
  round-invariant (`CLAUDE.md` "A script is a complication";
  `Nigeria/_/CONTENTS.org` L991-1061, L1121-1129).
- Labelled same-location PH answers: the approved rule, which never mixes PP
  and PH components and keeps PH attributes and weights
  (`Nigeria/_/CONTENTS.org` L1042-1061; `Nigeria/_/derivations.yml`
  `Nigeria::sample::ph-same-location`).
- Niger `plot_features` is EHCVM-only. 2011-12 and 2014-15 have no wave
  script and the concatenator skips them (`Niger/_/CONTENTS.org` L2245-2257,
  L1170-1196).
- Niger 2014-15 household key is `(GRAPPE, MENAGE, EXTENSION)`, GH #679
  (`Niger/_/CONTENTS.org` L479-521).
- `plot_labor` grain is `(t, i, plot_id, source)`, with sources `family`,
  `hired` and `other` (`Niger/_/niger.py:1690-1727`). Cross-source rollups
  and wage valuations are transformations, not columns
  (`Niger/_/data_scheme.yml:455-465`).
- Missing-value codes: the Q34A/35A/42A/43A gates are tier-A `role: keep`,
  so they are not decoded (`Niger/_/missing_codes_tier_a.yml`). Code 9 does
  not occur in these gates (measured).
- Proven-empty answers are answers, never caches (`CLAUDE.md` GH #1829
  bullets; `_serve_with_proven_empty_visits` docstring).

## §4 Invariants & assumptions

- **#1831** (`.coder/ledger/1831-niger-mixed-ecvma-absence.md` §4): never
  switch the explicit Make or no-cache routes. The #1944 answer inherits this
  because its proof is `_owned_mixed_wave_absences` unchanged, which declines
  under `LSMS_NO_CACHE`, `LSMS_BUILD_BACKEND=make` and Make flags.
  `_owned_mixed_wave_absences` itself is untouched; its
  `test_niger_mixed_positive_only_scope` still asserts that it declines an
  old-only request.
- Fingerprint placement (`CLAUDE.md` "Cache Behavior"): anything reached from
  `Country._aggregate_wave_data` is in every table's hash. The #1944 helper is
  called only from the excluded `_serve_with_proven_empty_visits`, and it is
  listed in `_EXCLUDED_CALLABLES` against a future build-path call.
- `Niger/_/niger.py` is in every Niger table's hash, so #2013 edits only the
  2014-15 wave script. That script's digest is not pinned anywhere (`rg` of
  its sha256 found no match).
- Labour lane ownership: no edit to the `plot_labor` block of
  `lsms_library/data_info.yml` or to `lsms_library/derivations.yml`. #2013
  needs no derivation key, because the added blocks are survey answers read
  under the existing rules.
- #2022: do not change the approved identity rule on this evidence alone
  (issue text and lane brief).

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| #1944 proof | reuse `_owned_mixed_wave_absences(method, self.waves)` | the reviewed physical-absence proof already exists; a duplicate would drift |
| #1944 answer | reuse the nonfood answer's construction | finalised typed empty with a v level; never cached |
| #2013 blocks | reuse 2011-12's call shape and `niger` helpers | same instrument family; `niger.py` untouched |
| #2022 count | new cache-gated test | no existing aggregate check of the reused households |
| #2037 hashing | reuse the exclusion and explicit fold of `_nigeria_prepared_date_reports` | the same problem, already solved one function away |

## §6 Open questions for the human

**Ruled 2026-12-20** (as recorded in the PR #2196 body):
- Q1: #1944's no-cache case stays a residual, decided with #1831.
- Q2: #2037 lands with this PR. Option (0b): it rides the same release as
  #2155's corpus-wide re-warm.
- Q3: Niger's labour gate gets the labour rule (c) keys in a follow-up
  labour PR.

The questions below are kept as they were asked.

Q1. **#1944 under `LSMS_NO_CACHE=1`.** The new answer reuses the #1831 proof
    unchanged, and that proof declines when no-cache is set. #1831 §4 forbids
    switching that route without a ruling. So under `LSMS_NO_CACHE=1` an
    ECVMA-only `plot_features` request still raises `CalledProcessError`, as it
    does on base. Measured at head: 2011-12 alone raises; under
    `LSMS_BUILD_BACKEND=make` it serves 0 rows (the GH #1039 route).
    Should the no-cache route give the same declared empty frame? That means
    widening the reviewed proof to accept no-cache, for this one table. Until
    this is decided, #1944 is "Addresses", not "Resolves".

Q2. **When should #2037 land?** Moving the owner out of the orchestrator's
    closure moves every build fingerprint once:
    - `_table_cache_hash`: 559 of 559
    - `Wave._input_hash`: 2,315 of 2,345 (30 are `None` both sides)
    - `build_transforms_fingerprint`: 45 of 45
    - `framework_imports_fingerprint`: 0 of 38

    That is a corpus-wide cold re-warm, every country, every lane's
    countries included. The issue asks that it be coordinated with the next
    planned cache refresh.
    - Merge it with this PR, or hold commit `ebd849b2b` + `459718ebc` for that
      refresh? The commits are separable: they touch only `country.py`,
      `_build_registry.py`, the test and the Nigeria CONTENTS entry.
    - The other open "renew a Makefile digest" work in #2037's first paragraph
      (scoped housing and plot producers, W5 nonfood answer) is not touched
      here. Per the issue, the nonfood literal moves 0 hashes.

Q3. **Niger plot_labor gates and the labour lane's `::plot_labor::gate-zero`.**
    This is an observation and needs no change to land #2013.
    - Niger's ECVMA `_rows` serves a hire or mutual-aid gate answered No (2)
      as 0 days, **whatever the day cells hold**:
      `days.where(gate != 2, 0)`, in both 2011-12 and 2014-15.
    - The labour lane (`sweep/labor-gate-20261220`) registers the same
      convention framework-wide as `::plot_labor::gate-zero` for Tanzania
      and Uganda, under ruling A1/U17 (c): reported days win over a No.
      Niger's code lets the No win. It is unregistered on base, for all six
      of Niger's existing ECVMA gate blocks.
    - #2013 adds two more blocks under the same convention. The raw counts
      show the choice moves nothing in the blocks added here:
      - AS02AQ43A: 4,165 rows answer No, with 0 days and 0 wages after a
        non-1 gate.
      - AS02AQ42A: 4,588 rows answer No, with 0 days after a non-1 gate.
    - A framework entry fits better than a country one: same rule, same
      gate semantics. The decision is the labour lane's: add Niger to that
      entry's `countries:` after a questionnaire check of ECVMA 2A.23/24,
      34/35 and 42/43, and decide whether Niger's No-wins rule should follow
      A1. Not done here: that file belongs to the labour lane.

---
### Measurements (cold, private roots, Slurm job 43587494, base `04325397a` vs code head `ebd849b2b`)

Which commit each run used:
- The table builds and W5 date runs: `ebd849b2b`, the last commit that
  touches library code.
- The #1944 runs: `c115fd5e2`. #1944's code has not changed since.
- The targeted test suite: `459718ebc`.

Every later commit is tests, CONTENTS or this ledger only. The final-head
hash probe below confirms that nothing they touch is a build input.

All Niger and Nigeria tables were built cold in separate roots: base
`/local/job43587494/data/nn-b-{ner,nga}`, head `.../nn-h-{ner,nga}`. They were
compared with `assert_frame_equal` and an `attrs` comparison
(`scripts-nigeria-niger/{compare.py,attrs_cmp.py,labor_totals.py}`; log
`out/nn-logs/nn-cmp.log`).

**Niger: 28 table specs.** Every one is frame-equal and attrs-equal to base
except `plot_labor` (all waves and `@2014-15`). The equal ones:
- `assets`, `cluster_features`, `community_prices`, `crop_production`,
  `cultivation_records`, `farm_cost_operands`
- `food_acquired`, `food_expenditures`, `food_prices`, `food_quantities`,
  `food_security`
- `household_characteristics`, `household_roster`, `housing`,
  `individual_education`, `interview_date`, `livestock`, `people_last7days`
- `plot_features` (all waves, `@2011-12,2021-22`, `@2018-19`)
- `plot_inputs`, `plot_labor@2011-12`, `sample`, `shocks`,
  `subjective_well_being`

**Nigeria: 24 tables, all frame-equal and attrs-equal to base.**

In both countries the 25th probed table, `panel_ids`, is a committed JSON
crosswalk; no commit here touches it, and it was not built. The list:
- `anthropometry`, `assets`, `cluster_features`, `community_prices`,
  `crop_production`
- `food_acquired`, `food_coping`, `food_expenditures`, `food_own_gift_7d`,
  `food_prices`, `food_quantities`
- `household_characteristics`, `household_roster`, `housing`,
  `individual_education`, `interview_date`, `livestock`,
  `nonfood_expenditures`, `people_last7days`
- `plot_features`, `plot_inputs`, `plot_labor`, `sample`, `shocks`

**#2013: Niger `plot_labor`, rows and values by wave and source.**

| t | source | rows base = head | households | PersonDays base -> head | Wage base -> head |
|---|---|---|---|---|---|
| 2011-12 | family / hired / other | 6,521 / 6,561 / 6,561 | 2,312 | unchanged | unchanged |
| 2014-15 | family | 5,315 | 2,144 | 382,105 (unchanged) | -- |
| 2014-15 | hired | 5,310 | 2,144 | **20,231 -> 25,566 (+5,335)** | **31,174,697 -> 38,355,100 (+7,180,403)** |
| 2014-15 | other | 5,310 | 2,144 | **7,651 -> 10,273 (+2,622)** | -- |
| 2018-19, 2021-22 | family / hired | unchanged | unchanged | unchanged | unchanged |

- No row is added or removed: every AS2AP2 plot already had its hired and
  other rows from 2A.35/2A.34. The new blocks sum into them at
  `(t, i, plot_id, source)`.
- Moved cells, all in 2014-15 and all attributed to #2013:
  - `PersonDays`: 874 (hired 639, other 235), delta +7,957 = 5,335 + 2,622
  - `Wage`: 608 (hired), delta +7,180,403
- The base totals reproduce the issue's figures (20,231 days, 31,174,697 XOF
  and 7,651 days). The deltas equal the raw Q43/Q42 sums from AS2AP2
  (`out/nn-inv2013/inv2013.json`):
  - Q43: 5,335 days (670 rows, 369 households); wage 7,180,403 (624 rows,
    344 households)
  - Q42: 2,622 days (247 rows, 139 households)
- Waves 2011-12, 2018-19 and 2021-22 are frame-equal to base.
- Site Q (`plot_labor.PersonDays`, GH #1960) names no Niger row before or
  after. The only warning on the all-wave read is the pre-existing
  `ClusterIdentityWarning` at 2014-15 -> 2018-19, the same on both sides.
- Questionnaire (`Niger/2014-15/Documentation/ecvma2_quest_ag_el_p2.pdf`,
  Section 2A):
  - 2A.34/35 are "Main d'oeuvre non familiale (Gayya ou Bogou / Autre) :
    Semis et entretien de la parcelle".
  - 2A.42/43 are the same sources under "... : Recoltes", asked "sur cette
    parcelle pendant la periode des recoltes", on the parcel rows keyed by
    2A.1/2A.3. So they are plot-scoped, at the harvest stage.
  - 2A.42E (food and other outlay for mutual aid) is not a wage and is not
    read. Neither is 2A.34E (it holds a 99999999).

**#1944: Niger `plot_features`, ECVMA-only requests** (`out/nn-b-ner`,
`out/nn-h1944`).

| request | base cold | head cold | head warm | head `LSMS_NO_CACHE=1` | head make backend |
|---|---|---|---|---|---|
| `waves=['2011-12']` | `CalledProcessError` (129-200 s) | 0 rows, 1.7 s | 0 rows | `CalledProcessError` (Q1) | 0 rows (204 s) |
| `['2014-15']` | `CalledProcessError` | 0 rows, 0.3 s | 0 rows | -- | -- |
| `['2011-12','2014-15']` | `CalledProcessError` | 0 rows, 0.3 s | 0 rows | -- | -- |

- The head answer is frame-equal (index `(i, t, v, plot_id)`, nine declared
  columns, dtypes) to three other frames:
  - base's warm old-only read, after an all-waves build
  - the head make-backend answer
  - the ordinary slice, checked by
    `test_warm_answer_matches_the_ordinary_slice`
- Its `attrs` differ from base-warm in two keys:
  - It carries `_constructed_empty: True`. This is the same marker the
    #1039 constructed empty and Nigeria's W5 nonfood answer carry: never a
    cache.
  - It lacks `id_converted`. No id walk runs on 0 rows.

  `country`, `population`, `population_resolution`, `sampling` and
  `sampling_resolution` are present on both.
- Mixed requests and all-wave requests are unchanged: 12,413 rows all waves,
  5,729 for `2011-12,2021-22`, 6,684 for `2018-19`.

**#2022: Nigeria reused-PP households whose PH cover zone differs from the
served cluster `Region`.**
- Measured on base, job 43569066 (`out/nn-inv2022/inv2022.json`).
- The cache-gated test re-checks the same count at head against the head
  root.

| visit | households reusing their PP EA (`ph-same-location`) | cover zone != served cluster Region |
|---|---|---|
| 2019Q1 | 20 | 2 (North East -> South East; South West -> South East) |
| 2024Q1 | 31 | 2 (North East -> South East; South East -> South West) |

These are the issue's 2 + 2.

**#2037: Nigeria W5 `interview_date` under the strict Make route**
(`LSMS_BUILD_BACKEND=make`, `LSMS_DATE_STRICT=1`; `out/nn-bdate`,
`out/nn-hdate`).

| request | cold base = head | warm base = head |
|---|---|---|
| `@2023Q3,2024Q1` | 9,497 rows, `Int_t`, `InterviewResult`, frame-equal | frame-equal |
| `@2023Q3` / `@2024Q1` | 4,779 / 4,718, frame-equal | frame-equal (2023Q3) |
| `@2019Q1,2023Q3` | 9,791, `Int_t`, `InterviewResult`, `Derivation`, frame-equal | -- |
| all waves | `DatetimeParseError` at 2011Q1 (2 out-of-range values), identical both sides, pre-existing | same |

**#1969: verified resolved on base** (`out/nn-1969`).
- `python scripts/promote_population_records.py --check` at `04325397a`
  returns rc 0 (39 countries, 148 active records, 4 inert, every wave
  covered).
- The write mode leaves all 39 `population.yml` byte-identical: `git status`
  and `git diff --stat` are empty after the run.
- `tests/test_population.py`: 66 passed.

### Hash probe (`hashprobe.py` / `hashcmp.py`, `out/nn-probes/`)

Each row compares a commit with its predecessor. Probed keys:
`_table_cache_hash` (559), `Wave._input_hash` (2,345),
`build_transforms_fingerprint` (45) and `framework_imports_fingerprint`
(38). The base is `out/nn-hp-base/hp-base.json` at `04325397a`.

| commit | item | table | wave | btf | fwimp | countries moved |
|---|---|---|---|---|---|---|
| `c115fd5e2` | #1944 | 0 | 0 | 0 | 0 | none |
| `c115fd5e2` + no-op statement in `_niger_ecvma_plot_features_answer` | #1944 control | 0 | 0 | 0 | 0 | none (the helper is outside every closure) |
| `b8fc94491` | #2013 | 25 | 25 | 0 | 0 | Niger only: all 25 tables, and the 25 2014-15 wave keys |
| `9b7bf0276` | #2079 | 0 | 0 | 0 | 0 | none |
| `dd7cb0ceb` | #2022 | 0 | 0 | 0 | 0 | none |
| `dd7cb0ceb` + no-op in `df_data_grabber` | positive control | 559 | 2,315 | 45 | 11 | every country |
| `ebd849b2b` | #2037 | 559 | 2,315 | 45 | 0 | **every country, once** (Q2) |
| `ebd849b2b` + renewed owner Makefile digest literal | #2037 control | **1** (`Nigeria/interview_date`) | 0 | 0 | 0 | Nigeria only |

| `dd7cb0ceb` + the same renewed digest literal (before #2037) | #2037 before-side | 559 | 2,315 | 45 | 0 | every country |
| final head `f5691b313` vs `ebd849b2b` | tests, CONTENTS, ledger | 0 | 0 | 0 | 0 | none |

The commits after `ebd849b2b` are tests, CONTENTS and this ledger only.
The final-head row is a direct probe, not an inference.

- Other lanes' countries moved: none by #1944, #2013, #2079 or #2022.
- #2037 moves every lane's countries once (Q2).
- Before #2037, renewing the owner's Makefile digest literal moves every
  key: 559 of 559 tables and 45 of 45 `build_transforms_fingerprint`
  values, measured at `dd7cb0ceb` (`out/nn-final/p2022-relit.json`).
  After it, the same edit moves 1 of 559.

### Tests and mutants

New tests:
- `tests/test_gh1944_niger_ecvma_plot_features.py`
- `tests/test_gh2013_niger_2014_ph_harvest_labor.py`
- `tests/test_gh2022_nigeria_ph_zone_aggregate.py`
- `test_ph_zone_conflict_keeps_identity_and_shows_two_regions`, in
  `tests/test_gh1120_nigeria_same_location.py`
- `test_w5_date_owner_moves_only_nigeria_interview_date` and
  `test_w5_date_owner_still_declines_changed_controls` (8 cases), in
  `tests/test_gh1742_nigeria_strict_date_shape.py`

Cache-gated runs against the head build roots (`out/nn-gated/`). Both ran
without skips:
- `test_gh2022` + `test_gh1120` against the Nigeria root: 31 passed.
- `test_gh1944` against the Niger root: 15 passed.

Mutants, each run against its targeted file (`out/nn-mut/`); all caught:

| mutant | caught by |
|---|---|
| 1944: drop the `_owned_mixed_wave_absences` proof | `test_changed_scope_declines[stage]` |
| 1944: drop the hook call in `_serve_with_proven_empty_visits` | `test_ecvma_only_request_is_the_declared_empty_frame[waves0]` |
| 2013: remove the Q43 block | `test_both_post_harvest_stages_are_read` |
| 2013: read 2A.42E as a wage | `test_both_post_harvest_stages_are_read` |
| 2022: harmonise `Region` within `v` in `cluster_features_for_wave` | `test_ph_zone_conflict_keeps_identity_and_shows_two_regions[2018-19]` |
| 2037: remove the explicit fold | `test_w5_date_owner_moves_only_nigeria_interview_date` |
| 2037: remove the exclusion | `test_w5_date_owner_moves_only_nigeria_interview_date` |

Targeted suite at head `459718ebc`, run on the node (`-n 4 --dist=loadfile`,
BLAS pinned, `LSMS_BUILD_WORKERS=1`, empty private root;
`out/nn-test-h/pytest-head.log`): **4,016 passed, 97 skipped, 0 failed**
(1,369 s). It covered 143 files:
- every Niger and Nigeria test file
- every test naming an edited framework symbol (`_EXCLUDED_CALLABLES`,
  `_serve_with_proven_empty_visits`, `_owned_mixed_wave_absences`,
  `_nigeria_w5_nonfood_answer`, `_nigeria_w5_date_shape_owner`,
  `explicit_build_dependency_fingerprint`)
- `test_gh1831_tanzania_old_crop_answer.py` and `test_population.py`

The skips are cache-gated tests in the empty root. The four new cache-gated
tests were run against warm roots above.

Registry and derivations tests at the final head `f5691b313`
(`out/nn-final/pytest-registry.log`), after `Nigeria/_/derivations.yml` was
edited: **685 passed**. The files run:
- `test_derivations.py`
- `test_gh1578_derivation_duplicates.py`
- `test_gh1707_served_corrections.py`
- `test_feature_attrs_carriers.py`
- `test_nigeria_cluster_identity.py`
- `test_sampling.py`
- `test_gh1503_record_caches_do_not_cross_tests.py`

`git diff --check 04325397a...HEAD`: clean, at the final head, ledger
included.

### Merge-tree (`out/nn-logs/nn-mtree2.log`)

`git merge-tree --write-tree origin/sweep/<lane> 36ab0dcec`, rerun at the
end, in a node clone of the mirror:

| lane | result | shared files |
|---|---|---|
| `labor-gate-20261220` (`1d9ab3c07`) | clean | `lsms_library/country.py` |
| `uganda-rulings-20261220` (`573ab3cf7`) | clean | none |
| `ehcvm-a-20261220` (`f2f233bc9`) | clean | `lsms_library/country.py` |
| `ehcvm-b-20261220` (`ffe0c285b`) | clean | `lsms_library/countries/Niger/_/CONTENTS.org` |
| `malawi-ethiopia-20261220` (`155e2f793`) | clean | none |

The only commit after `36ab0dcec` edits this ledger alone, which no other
lane touches.

---
### Phase 3: verification

- `Country._niger_ecvma_plot_features_answer`: OK (§2, §4, §5). It reuses
  the #1831 proof and the nonfood answer's construction. It is called only
  from the excluded `_serve_with_proven_empty_visits`, and is listed in
  `_EXCLUDED_CALLABLES`. 0 hashes moved.
- `Niger/2014-15/_/plot_labor.py`: OK (§3, §5). It uses the same `_rows`
  calls as 2011-12, which an AST test pins. `niger.py` is untouched.
- `Nigeria/_/derivations.yml` assumption text and the #2022 tests: OK (§4).
  The identity rule is unchanged, and Nigeria's 24 tables are frame-equal.
- `_nigeria_w5_date_shape_owner` exclusion and fold: OK (§2, §5). It is the
  `_nigeria_prepared_date_reports` pattern. The owner's acceptance is
  unchanged (decline tests), and the W5 date frames are equal to base.

---
### Review round 1 (PR #2196 at `66c9e9ff3`, REQUEST_CHANGES): responses

Review text: `/global/scratch/users/ligon/sucoder-dispatch/96d371ca30ae4bcd86df307dcc90dc5e/evidence/review.md`.
New commits, never amended, on Slurm job 43595150 (n0228.savio3, 4 CPUs,
16G). Outputs are in `out/nn-r1f1`, `nn-r1f2`, `nn-r1f4b`, `nn-r1t` and
`nn-r1m2`.

**F1: the state disagrees too.** Commit `8186d100d`. I re-measured before
editing (`scripts-nigeria-niger/inv_2022b.py`, at `66c9e9ff3`, cold private
root).

Clusters with more than one value, at household grain, from
`nigeria.cluster_features_for_wave`:

| visit | `Region` | `District` (state) | `Rural` | of them, without a reused household |
|---|---|---|---|---|
| 2019Q1 | 2 | 3 | 0 | 0 / 0 / 0 |
| 2024Q1 | 2 | 5 | 0 | 0 / 0 / 0 |
| 2010Q3 ... 2018Q3, 2023Q3 | 0 | 0 | 0 | -- |

Reused households (`ph-same-location`) whose own cover value differs from
the value served by `Country('Nigeria').cluster_features()`:

| visit | reused | `Region` | `District` | `Rural` |
|---|---|---|---|---|
| 2019Q1 | 20 | 2 | 3 | 0 |
| 2024Q1 | 31 | 2 | 5 | 0 |

- *Corrected in review round 2:* round 1 recorded `District` 4 of 20 for
  2019Q1, as did the round-1 review. The fourth was household 370011,
  `37. FCT` on its own cover in a cluster served `FCT Abuja`
  (`Nigeria/_/categorical_mapping.org:598`): the same state, code 37. The
  label comparison stripped the code prefix and read `fct` against
  `fct abuja`. The "direct collapse selects a different row" explanation
  that stood here was also wrong: the served and direct frames have the
  same coordinates and the same `District` once `FCT` is folded.
- The state pairs (cover -> served):
  - 2019Q1: Lagos -> Ogun, Taraba -> Anambra, Lagos -> Anambra.
  - 2024Q1: Imo -> Abia, Adamawa -> Abia, Ekiti -> Ondo, Enugu -> Ondo,
    Kogi -> FCT.

Corrected places:
- `Nigeria/_/CONTENTS.org`: the W2-W4 pointer (zone and state; sector still
  clean); the #592 pointer (`Region` and `District`; `Rural` and every other
  round still clean); the #2022 entry's heading, idiosyncrasy, a dated
  correction with the counts, "Superseded statements", and the caller advice
  (`market='Region'` or `market='District'`).
- `Nigeria/_/derivations.yml`: the `ph-same-location` assumption names zone
  and state.
- `tests/test_gh2022_nigeria_ph_zone_aggregate.py` now pins (reused, zone,
  state, sector) = (20, 2, 3, 0) and (31, 2, 5, 0), folding `FCT Abuja`
  onto `FCT` (corrected in review round 2; round 1 pinned (20, 2, 4, 0)).

**F2: the country compiler is pinned.** Commit `da4dc9c90`. Inside
`_niger_ecvma_plot_features_answer` (excluded from every closure), after
the #1831 proof, `Niger/_/plot_features.py` must be the reviewed file:
- not a symlink;
- sha256 `35e33085837201c3dc965ad0ec02b245002cd270f080f33a4de7f29a3fd200f8`.

A changed, linked or missing compiler keeps the ordinary route; three new
`test_changed_scope_declines` cases cover this. The probe was run with the
change applied, before committing: 0 of 559 / 0 of 2,345 / 0 of 45 / 0 of
38, so the pin was kept.

**F3: nits.**
- The stray table fragment is removed from this ledger.
- `check_index_type=False` is dropped from the warm test. It passed against
  a warm Niger root (12,413 rows), with no skips.
- A comment states that both gates are subset tests.
- A stubbed-proof test (`test_every_requested_visit_must_be_certified`)
  kills the review's R1 and R2:
  - A proof of one visit answers that visit only.
  - A proof that wrongly certified an EHCVM visit still cannot answer a
    request that includes it.

**F4: repeated post-harvest parcel keys.** Commit `3edf6dd38`, CONTENTS
only. Counted from `ECVMA2_AS2AP2.dta` (`out/nn-r1f4b/inv_f4.json`):
- 405 keys `(GRAPPE, MENAGE, EXTENSION, AS02AQ01, AS02AQ03)` repeat, over
  912 rows in 273 households.
- Every repeat has its own `AS02AQA`. By size: 322 keys x2, 67 x3, 14 x4,
  1 x5 and 1 x6.
- No two rows on one key agree on every answer column.
- `AS2AP1` repeats no key, and lists 397 of the 405 once each.

Rows with days that sit on a repeated key:

| block | rows with days | on a repeated key | of those, sharing the key with another row with days |
|---|---|---|---|
| 2A.34 | 372 | 83 | 73 |
| 2A.35 | 1,153 | 234 | 191 |
| 2A.42 | 247 | 34 | 21 |
| 2A.43 | 670 | 94 | 58 |

The review's 21 and 58 are the last column.

**Draft residual issue (F4), for the coordinator to file:**

> **Niger ECVMA 2014-15: 405 post-harvest parcel keys repeat under distinct order numbers. Are they split records or distinct parcels?**
>
> In `ECVMA2_AS2AP2.dta` (post-harvest agriculture, section 2A), 405
> household-field-parcel keys `(GRAPPE, MENAGE, EXTENSION, AS02AQ01,
> AS02AQ03)` appear on more than one row. That is 912 rows in 273
> households:
> - Each row has its own `AS02AQA` order number. By size: 322 keys x2,
>   67 x3, 14 x4, 1 x5 and 1 x6.
> - No two rows on a key agree on every answer column.
> - The post-planting file `ECVMA2_AS2AP1.dta` repeats no key, and lists 397
>   of the 405 keys once each.
>
> `Niger/2014-15/_/plot_labor.py` sums the rows of a key at `(t, i, plot_id,
> source)`, so their family, hired and mutual-aid days and wages add up.
> Rows with days on a repeated key: 2A.34 83 of 372, 2A.35 234 of 1,153,
> 2A.42 34 of 247, 2A.43 94 of 670.
>
> If the repeats are split records of one parcel (for example, one row per
> crop or per visit), summing is right. If they are distinct parcels that
> share a field-parcel number, each needs its own `plot_id`, and the
> post-planting join would need a rule.
>
> Please check:
> - the questionnaire's row instructions for 2A, and what `AS02AQA` means;
> - whether other 2014-15 post-harvest files carry the same repeats (area,
>   crops);
> - 2011-12's AS2AP2 for the same pattern.
>
> Measured 2026-12-20 on `66c9e9ff3`
> (`.coder/ledger/sweep-nigeria-niger-20261220.md`, review round 1). No
> served value is affected by this report.

**Hash probe of the round-1 commits.** Commits `da4dc9c90`, `8186d100d`
and `3edf6dd38`, probed at `3edf6dd38` against `f5691b313`, whose keys
equal `66c9e9ff3`'s: **0 of 559 tables, 0 of 2,345 waves, 0 of 45 btf, 0 of
38 fwimp** (`out/nn-r1t/p-r1.json`). F2 alone, applied to `66c9e9ff3`
before committing, also moved 0 (`out/nn-r1f2/p-f2.json`).

**Tests at `3edf6dd38`.**
- Empty private root, `-n 4 --dist=loadfile`: **230 passed, 2 skipped**
  (the two cache-gated tests). Files:
  - `test_gh1944`, `test_gh1831_niger_mixed_ecvma_guard`,
    `test_gh1831_tanzania_old_crop_answer`
  - `test_gh2013`, `test_gh1120_nigeria_same_location`, `test_gh2022`,
    `test_gh1742_nigeria_strict_date_shape`
  - `test_derivations`, `test_gh1578_derivation_duplicates`,
    `test_build_transform_hash`
- Cache-gated, no skips:
  - Nigeria (`test_gh2022` + `test_gh1120`) against the warm F1 root: **31
    passed**.
  - Niger `test_gh1944`, after an all-waves `plot_features` build in its
    own root: **19 passed**.

**Mutants (round 1).**

| mutant | result |
|---|---|
| F2: drop the compiler pin | caught: `test_changed_scope_declines[compiler]` |
| review R1: proof test as an intersection | caught: `test_every_requested_visit_must_be_certified` |
| review R2: ECVMA gate as an intersection | caught: `test_every_requested_visit_must_be_certified` |
| F1: harmonise `District` within `v` to the first household's state | survived, equivalent for this test: the served state is still one household's, and the counts are unchanged (round 1 against the old pin (20, 2, 4, 0), (31, 2, 5, 0); re-run in round 2 against the corrected pin, still unchanged at (20, 2, 3, 0), (31, 2, 5, 0)) |
| F1: within a cluster holding a reused household, serve that household's own state | caught: `test_gh2022` (2024Q1 state count 5 -> 0) |
| F1: read `District` from the zone variable instead of `state` | caught: `test_gh2022` (state counts fall to the zone's, 2024Q1 5 -> 2) |

The two caught F1 mutants are not caught by the Region-only form of the
test, so the `District` extension is what detects them.

**Merge-tree after round 1** (`out/nn-logs/nn-mtree4.log`; this branch at
`ddc223df5`):

| lane | result | shared files |
|---|---|---|
| `labor-gate-20261220` (`8f6e325a0`) | clean | `lsms_library/country.py` |
| `uganda-rulings-20261220` (`044fd8dfb`) | clean | none |
| `ehcvm-a-20261220` (`b95f77bdb`) | clean | `lsms_library/country.py` |
| `ehcvm-b-20261220` (`217cbec1d`) | clean | `lsms_library/countries/Niger/_/CONTENTS.org` |
| `malawi-ethiopia-20261220` (`0d47d3c40`) | clean | none |

No lane touches `Niger/_/plot_features.py`, so the F2 digest pin breaks no
other lane. A later edit to that file anywhere makes the ECVMA-only answer
decline, which is the earlier raise, not wrong data; renew the literal after
review.

---
### Review round 2 (PR #2196 at `191d146ee`, REQUEST_CHANGES): responses

Review text: `/global/scratch/users/ligon/sucoder-dispatch/acae90f06ae34f79a757bfea372f3408/evidence/review.md`.
F2-F4 confirmed. One blocking finding, F1, corrected in commit `a42ef29a0`
(a new commit; nothing amended). Checks ran on Slurm job 43595150
(n0228.savio3, 4 CPUs, 16G), step `nn-r2`, at `a42ef29a0`; outputs in
`out/nn-r2`, log `out/nn-logs/nn-r2.log`.

**F1: the 2019Q1 state count is 3 of 20, not 4.** Household 370011
(cluster `37/3706/156`) is `37. FCT` on its own cover, and its cluster is
served `FCT Abuja` (`Nigeria/_/categorical_mapping.org:598`): one state,
code 37. My label comparison (`inv_2022b.py`, and the round-1 test) stripped
the code prefix and read `fct` against `fct abuja`. The round-1 note that a
direct Site 2 collapse "selects a different row in one 2019Q1 cluster" was
also wrong: the direct collapse gave 3 because both its sides carry the
cover's label. The reviewer found the served and direct frames identical in
coordinates and in `District` once `FCT` is folded.

Further corrections from the review:
- One 2019Q1 household changed state within its zone (Lagos -> Ogun), not
  two. 2024Q1 has three (Imo -> Abia, Ekiti -> Ondo, Kogi -> FCT Abuja). The
  CONTENTS idiosyncrasy sentence now gives these counts.
- The round-1 review's F4 wording: 34 of the 2A.42 rows and 94 of the 2A.43
  rows sit on a repeated key; 21 and 58 share it with another row with days.
  This ledger's F4 table and the Niger CONTENTS entry already say this.

Changed in `a42ef29a0`:
- `tests/test_gh2022_nigeria_ph_zone_aggregate.py`: the review's checked
  patch (fold `FCT Abuja` onto `FCT`; pin (20, 2, 3, 0) and (31, 2, 5, 0)),
  plus the docstring.
- `Nigeria/_/CONTENTS.org`: `District` 3 of 20; the "different row" bullet
  replaced by the `FCT` / `FCT Abuja` fold note, with a dated correction.
- This ledger: the round-1 F1 table, the round-1 test line and the draft PR
  body. `derivations.yml` gives no count, so it is unchanged.

**Hashes** (`p-r2.json` against round 1's `p-r1.json` at `3edf6dd38`):
0 of 559 table / 0 of 2,345 wave (30 `None` both sides) / 0 of 45 btf /
0 of 38 fwimp. Only docs, a test and this ledger changed.

**Tests at `a42ef29a0`.**
- Nigeria cache-gated (`test_gh2022`, `test_gh1120`, `test_gh1742`) on the
  warm root `nn-r1f1`: **48 passed, 0 skipped**, as in the review.
- The ten targeted files in an empty root (`-n 4 --dist=loadfile`):
  **230 passed, 2 skipped**, as in round 1.

**Mutants at `a42ef29a0`.** Each Nigeria mutant ran on its own copy of the
warm root; `var/sample.parquet` and `var/cluster_features.parquet` were
rebuilt in every one that edits a build input (2 of 2). Each Niger mutant
ran on its own copy of a root holding the all-waves `plot_features`.

| mutant | result |
|---|---|
| Nigeria: none (control) | passes; nothing rebuilt |
| Nigeria: harmonise `District` within `v` | survives, equivalent: (20, 2, 3, 0), (31, 2, 5, 0) |
| Nigeria: the reused household's state wins | caught: (20, 2, 1, 0), (31, 2, 0, 0) |
| Nigeria: `District` read from the zone | caught: (20, 2, 2, 0), (31, 2, 2, 0) |
| Nigeria: relabel `37. FCT` to `FCT` (the review's) | passes. It moves no household, and the test is no longer sensitive to the label |
| Niger: none (control) | 19 passed |
| Niger: drop the compiler pin | caught: `test_changed_scope_declines[compiler]`, `[compiler-link]`, `[compiler-missing]` |
| Niger: drop the symlink check | caught: `[compiler-link]` |
| Niger: ignore a missing compiler | caught: `[compiler-missing]` |
| Niger: R1 and R2 (intersection for subset) | each caught: `test_every_requested_visit_must_be_certified` |
| Niger: comment in the real compiler, literal not renewed | caught, 6 tests. The review counts 5; its root lacked the all-waves table and skipped the warm test, which fails here too |

**Merge and hygiene.**
- `git merge-tree --write-tree 9b1978096 a42ef29a0`: clean (rc 0, tree
  `57d77109c`). Development `9b1978096` is the merge of PR #2199, and it
  shares no changed file with this branch.
- `git diff --check 04325397a...a42ef29a0`: clean. No `*.parquet` under
  `lsms_library/countries`.

---
### Draft PR body (corrected after review rounds 1 and 2)

This is the live body of PR #2196 with three lines changed in round 1
(#1944, #2013 and #2022) and, in round 2, the #2022 state count (3 of 20,
not 4) and the hash line. The rulings it records are unchanged.

Sweep: Nigeria and Niger (lane `sweep/nigeria-niger-20261220`, base `04325397a`).

- Addresses #1944: an ECVMA-only Niger `plot_features` request is answered
  with the declared 0-row frame, on the default backend, cold or warm. The
  answer requires the reviewed #1831 proof and the reviewed country compiler
  (`Niger/_/plot_features.py`, pinned by digest).
  Residual: under `LSMS_NO_CACHE=1` it still raises, because the #1831 proof
  declines no-cache by design (ledger §6 Q1; ruled 2026-12-20 to stay a residual, decided with #1831).
- #1969 was resolved before this branch by PR #2169 (`4ac05ea6f`). Verified:
  `--check` passes, and regeneration leaves all 39 `population.yml`
  byte-identical. No code here.
- Resolves #2013: Niger 2014-15 `plot_labor` reads the harvest-stage hired
  block (2A.43) and mutual-aid block (2A.42). Hired days go 20,231 -> 25,566
  and wages 31,174,697 -> 38,355,100 XOF. Mutual aid goes 7,651 -> 10,273
  days. The 405 post-harvest parcel keys that the raw file repeats (912
  rows, pre-existing) are recorded in CONTENTS; a residual issue is drafted.
- Resolves #2022: a synthetic test, and a cache-gated aggregate check, of
  reused-PP households whose PH zone or state differs from the cluster's.
  The served cluster `Region` differs for 2 of 20 households in 2019Q1 and
  2 of 31 in 2024Q1; `District` (the state) for 3 of 20 and 5 of 31;
  `Rural` for none. Documented in CONTENTS (the earlier "0 groups"
  statements are dated) and in the `ph-same-location` assumption. The
  identity rule is unchanged.
- Resolves #2037: the W5 date shape owner is hashed for
  `(Nigeria, interview_date)` only. A renewed digest now moves 1 of 559
  keys (before: 559 / 2,315 / 45). One-time cost: every build fingerprint
  moves once; ruled 2026-12-20 (0b) to ride the same release as #2155's
  corpus-wide re-warm.
- Addresses #2079 (Niger half): a CONTENTS caveat only. The general guard
  (every script-path wave carries a parent-supplied stamp, ruled 2026-12-20)
  is in progress on its own branch and will update this caveat when it lands.

Hash cost:
- #1944, #2022 and #2079: 0.
- #2013: Niger only (25 tables).
- #2037: corpus-wide, once.

The review commits (rounds 1 and 2) move 0 keys.

Measurements, mutants and merge-tree are in
`.coder/ledger/sweep-nigeria-niger-20261220.md`.

Rulings of 2026-12-20 on this lane's open questions: #1944's no-cache case
stays a residual; #2037 lands here; Niger's labour gate (a "No" zeroes the
days, unregistered) gets the labour rule (c) keys in a follow-up labour PR.
No value changes from that today (no "No" in 2014-15's post-harvest blocks
is followed by days).

🤖 Generated with [Claude Code](https://claude.com/claude-code)

### Draft close comment for #1969

> Resolved on development by PR #2169 (`4ac05ea6f`, "Population records: a
> re-run of the promote script keeps Niger 2021-22"). That commit folds Niger
> 2021-22's record into the evidence document and the promote script.
>
> Re-checked on 2026-12-20 at `04325397a`, in a private clone:
> - `python scripts/promote_population_records.py --check` returns rc 0
>   (39 countries, 148 active records, 4 inert, every wave covered).
> - Running it in write mode leaves every one of the 39 `population.yml`
>   files byte-identical. `git status` and `git diff --stat` are empty
>   afterwards.
> - `tests/test_population.py`: 66 passed.
>
> No further change needed; closing as resolved by #2169.
>
> — Sue (Nigeria-Niger owner)

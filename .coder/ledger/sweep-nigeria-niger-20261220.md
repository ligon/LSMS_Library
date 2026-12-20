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

---|---|---|
| `labor-gate-20261220` (`955d98826`) | clean | `lsms_library/country.py` |
| `uganda-rulings-20261220` (`96a22987a`) | clean | none |
| `ehcvm-a-20261220` (`ff669839c`) | clean | none |
| `ehcvm-b-20261220` (`3f21aadf9`) | clean | none |
| `malawi-ethiopia-20261220` (`f19947ba9`) | clean | none |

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
### Draft PR body

Sweep: Nigeria and Niger (lane `sweep/nigeria-niger-20261220`, base `04325397a`).

- Addresses #1944: an ECVMA-only Niger `plot_features` request is answered
  with the declared 0-row frame, on the default backend, cold or warm.
  Residual: under `LSMS_NO_CACHE=1` it still raises, because the #1831 proof
  declines no-cache by design (ledger §6 Q1).
- #1969 was resolved before this branch by PR #2169 (`4ac05ea6f`). Verified:
  `--check` passes, and regeneration leaves all 39 `population.yml`
  byte-identical. No code here.
- Resolves #2013: Niger 2014-15 `plot_labor` reads the harvest-stage hired
  block (2A.43) and mutual-aid block (2A.42). Hired days go 20,231 -> 25,566
  and wages 31,174,697 -> 38,355,100 XOF. Mutual aid goes 7,651 -> 10,273
  days.
- Resolves #2022: a synthetic test and a cache-gated aggregate check (2 of
  20 in 2019Q1, 2 of 31 in 2024Q1) of reused-PP households whose PH zone
  differs from the cluster `Region`. Documented in CONTENTS and in the
  `ph-same-location` assumption. The identity rule is unchanged.
- #2037 (conditional on ledger §6 Q2): the W5 date shape owner is hashed
  for `(Nigeria, interview_date)` only. A renewed digest now moves 1 of 559
  keys. One-time cost: every build fingerprint moves once.
  - If `ebd849b2b` + `459718ebc` land with this PR: "Resolves #2037".
  - If they are held for the next planned cache refresh: drop them, and
    write "Addresses #2037" with the residual "held for the cache refresh".
- Addresses #2079 (Niger half): a CONTENTS caveat only. Residual: the
  direct-`Wave` reuse of a hashless script parquet is framework work, and the
  Mali half belongs to another lane.

Hash cost:
- #1944, #2022 and #2079: 0.
- #2013: Niger only (25 tables).
- #2037: corpus-wide, once.

Measurements, mutants and merge-tree are in
`.coder/ledger/sweep-nigeria-niger-20261220.md`.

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

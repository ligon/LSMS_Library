# Prior-Art Ledger — sweep-tanzania-20261218 (#2003, #449, #2098, #2105, #2113)

> Per-task ledger for the Tanzania lane of the 2026-12-18 ISA backlog sweep.
> Branch `sweep/tanzania-20261218`, base `af21638a8`. Inherits `STANDING.md`;
> cites `CLAUDE.md` and `lsms_library/data_info.yml` rather than copying them.

**Search tier used:** ripgrep+git floor. The GitNexus MCP server did not
connect (CONNECTION_CLOSED), so call sites were swept with `rg`, as
`CLAUDE.md` § "Code intelligence" allows.

## §1 Task, restated
One code fix and four documentation notes, all on Tanzania.
- **#2003.** The script-path wave table `plot_labor` for 2019-20 (NPS-SDD,
  Extended Panel) read `AG_SEC_3A.dta` alone. That file has the family-labor
  gates and roster IDs but not the days, so the wave served hired rows only.
  The days are in the companion `AG_SEC_3A_time.dta`. Merge them in the wave
  script, re-pin the Independent Wave Leaves digest in `_/data_scheme.yml`,
  and correct the prose.
- **#449, #2098, #2105, #2113.** Dated `CONTENTS.org` notes (one also in
  `_/449_OFFICIAL_BRIDGE.md`). No served value changes and no hash moves.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `plot_labor_for_wave` | `Tanzania/_/tanzania.py:1938-2043` | hired rows from `ag3a_73`/`ag3a_74_*`; family rows from any column with prefix `ag3a_72c_`/`g_`/`k_` + digits, clamped and summed `min_count=1`; family row kept where the total is not NA | #905 suites, gh1831 fixtures | reuse unchanged |
| `_clamp_days` | `tanzania.py:1931`, ceiling `_PLOT_LABOR_DAY_CEILING = 730` (`:1928`) | per-cell clamp | yes | reuse |
| `format_id` | `local_tools.py:4541` | canonical id string (`7.0` -> `'7'`) | yes | reuse for the merge key |
| Independent Wave Leaves gate | `country.py:527-533` (`_OwnedWaveScope.admits`), `:7813-7849` | admits a wave leaf only if `cached_file_hash(script)` equals the pin and the Makefile digest matches | gh1831 suites | re-pin 2019-20 only |
| `Tanzania/_/plot_labor.py` | country concatenator | concatenates 2019-20 + 2020-21, `id_walk` | gh1287 | unchanged |
| `2020-21/_/plot_labor.py` | wave script | family days come from `ag_sec_3a.dta` itself | yes | the model for 2019-20 |
| `examples/tanzania_nps_agriculture.py` | `:300-350` | R1-R4 original family-work reader with roster join | gh2097 | not used (2008-15 is not wired) |

## §3 Definitions & conventions in force
- `plot_labor` grain `(t, i, plot_id, source)`; `PersonDays` = reported
  person-days; family = sum over members and tasks of the day cells:
  `Tanzania/_/data_scheme.yml`, `plot_labor` entry (comment), and
  `tanzania.py:1938-2043`.
- `materialize: make`. The rule `../%/_/plot_labor.parquet:` has no
  prerequisites (`Tanzania/_/Makefile:153`), and the make digest `8f1de8bc…`
  is pinned for five tables, so the Makefile is not touched.
- Build-time source dependencies are tracked by string-literal
  `get_dataframe('../Data/…')` reads (sidecar md5 in the content hash):
  `CLAUDE.md` § "Cache Behavior", limitation (a).
- "Derived Values" (`CLAUDE.md`): a sum over members and tasks is an operation.
  2020-21 family rows and the hired rows already use this sum without a
  registration (`Tanzania/_/derivations.yml` has no `plot_labor` key). 2019-20
  now uses the same operation, so no new kind of construction is introduced.
  The registration gap is listed in §6.
- `CONTENTS.org` is excluded from every hash (`_ORG_HASH_SKIP`), and `_/*.md`
  is not a build-input suffix. Both are measured below.

## §4 Invariants & assumptions
- **Idiosyncrasies named (from `CONTENTS.org`, read in full):**
  - 2019-20 is the Extended Panel only, 1,184 households keyed `sdd_hhid`
    `NNNN-NNN-NNN` (`tanzania-panel-design.md`).
  - The `2008-15/` folder backs four logical waves via `wave_folder_map`
    (`multi-round-waves.md`) and has no plot-labor producer (the
    `absent_alias_groups` in `data_scheme.yml:11-49`).
  - `r_hhid`/`UPHI` are many-to-many, so 488 Extended keys repeat in round 4.
  - 2014-15 pools two disjoint sub-panels (Extended 989, Refresh 3,352), and
    Refresh has no `strataid`.
  - `tanzania.py` is digest-pinned by the #905 tests
    (`tests/test_tanzania_labor_singletons_20261109.py:66-85`,
    `tests/test_gh905_tanzania_signed_sums.py:36-51`).
  - `CONTENTS.org:3172-3173` ("SDD roster IDs are not family days") and
    `:3652-3654` ("still yields no family rows") were true of `AG_SEC_3A` alone.
- **Contradiction found and reported:** the wave-script docstring and
  `tanzania.py:1954-1958` say 2019-20 family days are "not reported". They
  are reported, in the companion file. The two `CONTENTS.org` passages now
  carry dated pointers to the new entry. `tanzania.py` is left stale (§6).
- `plotnum` is float64 in `AG_SEC_3A` and int8 in `AG_SEC_3A_time`, so the
  merge uses `format_id` keys.
- **#2105:** the served 2014-15 `weight` is the UPD's (`2008-15/_/sample.py:19`),
  NaN included. No substitution without a ruling.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| 2019-20 family `PersonDays` | reuse `plot_labor_for_wave` | its prefix selection already finds `ag3a_72[cgk]_N` once they are merged onto 3A; no `tanzania.py` edit, so no #905 re-pin |
| merge key | extend: `format_id` on `(sdd_hhid, plotnum)`, `validate='one_to_one'` | dtype differs between the files |
| merge guard | new, in the wave script | refuse a null plot key, unequal key sets, a repeated plot, any disagreeing shared non-key column (36: gates, roster IDs, `interview__key`, `plotname`, `plotid_nps4`), a file without the 3 gates and 30 ID slots, ≠30 day slots, a slot already in 3A, a listed worker without days, or zero family rows; a silent fall-back to hired-only is the defect itself (widened on review of PR #2173, 2026-12-19) |

## §6 Open questions for the human
- **3B short rains** (`AG_SEC_3B_time.dta`): its 30 day slots hold 1,126
  observed day values, 1,106 with a roster ID in the same slot and 20
  without, plus 105 roster IDs without days.
  2020-21 serves long rains only. Serving 3B is a separate decision (residual
  R-2003 below).
- **`tanzania.py:1954-1958, 2017`** still say 2019-20 records no days. The
  fix needs an inverse in `tests/tanzania_crop_marker_oracle.py`; bundle it
  with the next change that re-pins `tanzania.py`.
- **Registration of the plot-labor sums** (family and hired, both waves)
  under "Derived Values": a corpus-style decision, not taken here.
- **#2105 ruling**, options a/b/c from triage; triage recommends (a), keep
  the UPD weights.
- **#2102**: the coordinator bundled its scope note into this PR
  (`454d17265`, `data_scheme.yml`), and this lane corrected the same false
  statement in `people_last7days.py`'s docstring (`b79b75723`). Whether the
  2008-15 labor items can populate `people_last7days` is not assessed (the
  #2102 residual). The original-round labor files held are round 1's
  `NPS-R1/SEC_B_C_D_E1_F_G1_U.dta` and, for the Extended Panel's 989
  round-4 households, `2014-15-EXT/.../hh_sec_e.DTA` (`967fa8b4c`).

---
## Measurements

All counts are aggregate; no identifier was printed. The scripts are in
`/global/scratch/users/ligon/tmp/sue-compute/tz-owner/scripts/`, and the
outputs in `/global/scratch/users/ligon/tmp/sue-compute/out/` under
`tz-owner-local/`, `tzown-base-af21638/`, `tzown-head-ad452fa/` and
`tzown-tests2-f499f1b/`.

### #2003 plan verification (held blobs, `verify_2003_*.py`)
- Both files have 2,305 rows, unique on `(sdd_hhid, plotnum)`, with the same
  2,305 keys after `format_id`. Every shared column agrees on all 2,305:
  `interview__key`, `plotname`, `plotid_nps4`, gates `ag3a_72a/e/i`, and the
  30 roster-ID slots `ag3a_72b/f/j_N`.
- The time file adds `ag3a_72c/g/k_1..10`, labelled "How many days did
  [NAME] spend on …", and `ag3a_72d/h/l_1..10`, "How many hours per day …".
  2020-21's `ag_sec_3a.dta` asks the same quantities in other words
  ("Number of days [NAME] spent on …", "Number of hours per day …"); the
  variable names are the same.
- 7,118 day slots are observed; all are integers from 0 to 70, 13 are zeros,
  and there is no 98/99/999 and nothing over 730. Each day slot has a roster
  ID in the same slot, and all 7,118 IDs resolve to `HH_SEC_B` on
  `(sdd_hhid, sdd_indid)`; no ID lacks its days. Days appear only on Yes
  gates, and every Yes has days. 1,031 plots answer the gates; 1,017 have
  at least one Yes and 14 answer No to all three. The same 1,031 plots
  answer `ag3a_73`.
- The helper on 3A plus the merged days: hired 1,031 rows, 608 households,
  8,517 days, 46,491,540 TSH, frame-equal to 3A alone. Family 1,017 rows,
  605 households, 61,246 days, all positive. Households with any positive
  labor go from 219 to 608. The counts are identical after the 2019-20
  `id_walk`.

### Cold build, base `af21638a8` vs `ad452faa9` (private roots on n0041, `measure_tz.py`, `compare_tz.py`)
`Country('Tanzania')` with all waves, every table in `data_scheme`, compared
with `assert_frame_equal(check_exact=True)`:
- **Frame-equal (25 tables + 1 dict):** `sample`,
  `household_geovariables`, `plot_geovariables`, `cluster_features`,
  `shocks`, `household_roster`, `individual_education`, `anthropometry`,
  `life_satisfaction`, `food_coping`, `interview_date`, `food_acquired`,
  `assets`, `housing`, `plot_features`, `crop_production`, `plot_inputs`,
  `people_last7days`, `livestock`, `community_prices`,
  `community_cluster_xwalk`, `food_expenditures`, `food_prices`,
  `food_quantities`, `household_characteristics`; `panel_ids` (dict) equal.
  Warning categories are identical for every table.
- `nutrition`: Tanzania has none (`AttributeError` on both sides).
- `plot_labor`, 8,627 -> 9,644 rows:

| wave | source | base rows / hh / PersonDays / Wage | head rows / hh / PersonDays / Wage | slice |
|---|---|---|---|---|
| 2019-20 | hired | 1,031 / 608 / 8,517 / 46,491,540 | same | frame-equal |
| 2019-20 | family | 0 | 1,017 / 605 / 61,246 / 0 | new |
| 2020-21 | hired | 3,838 / 2,257 / 17,301 / 128,772,879 | same | frame-equal |
| 2020-21 | family | 3,758 / 2,217 / 245,456 / 0 | same | frame-equal |

Households with positive labor: 2019-20 219 -> 608; 2020-21 2,257 -> 2,257.
The data was built at `ad452faa9`. The later commits are documentation, and
their hashes are byte-identical to it (next section), so head serves these
frames.

### Hash probe (`hash_probe.py`, `hash_compare.py`; every country)
559 `Country._table_cache_hash`, 2,345 `Wave._input_hash` (30 are `None`
on both sides), 45 `build_transforms_fingerprint`, 169
`framework_imports_fingerprint`.

| comparison | `_table_cache_hash` | `_input_hash` | btf | fif |
|---|---|---|---|---|
| base -> #2003 `ad452faa9` | 27/559, all Tanzania | 27/2,345, Tanzania 2019-20 only | 0/45 | 0/169 |
| #2003 -> head `f499f1b54` (4 doc commits) | 0 | 0 | 0 | 0 |
| base -> head | 27 (Tanzania) | 27 | 0 | 0 |
| control: no-op line in `local_tools.format_id` | 559/559 | 2,315/2,345 | 45/45 | 100/169 |
| control: comment added to Tanzania `_/categorical_mapping.org` | 27 (Tanzania) | 162/162 Tanzania | 0 | 0 |
| control: section added to Tanzania `_/CONTENTS.org` | 0 | 0 | 0 | 0 |
| dependency: `2019-20/Data/AG_SEC_3A_time.dta.dvc` md5 changed, on the #2003 tree | 1 (`Tanzania/plot_labor`) | 1 (`Tanzania/2019-20/plot_labor`) | 0 | 0 |
| the same sidecar change, on the base tree | 0 | 0 | 0 | 0 |

`data_scheme.yml` is a country-hash input, not a wave-hash input, which is why
only the 2019-20 wave hashes move. The dependency rows (2026-12-19,
`hash/summary_dep.txt`) show the new source is tracked: its sidecar md5 moves
exactly the one wave and one country hash that read it, and nothing on base,
whose script does not read it.

### #2105 / #2098 / #449 / #2113 re-checks (`doc_recheck*.py`)
See the dated `CONTENTS.org` notes. All issue figures reproduced, plus:
- **#2105:** the Refresh control agrees on all 3,352; the 42 differences are
  ratios of 1.0412 (31) and 1.1342 (11), not aligned with stratum or cluster;
  the two missing UPD weights are exactly the two served NaN `weight` rows
  in 2014-15 `sample()`.
- **#2113:** every unmatched person's household is on the roster.

### Tests
- **New:** `tests/test_gh2003_tanzania_sdd_family_days.py`. The data-free tier
  runs the real wave script on invented frames read by file name: family days
  from the time file, hired rows equal to the helper on 3A alone, six
  refusals, literal-path reads, and the live pin. The `requires_s3` tier
  checks the served 2019-20 counts.
- **Changed:** `tests/test_gh1831_tanzania_plot_publication.py` stock fixture
  gains an invented `AG_SEC_3A_time.dta`, with rows reversed, a float plot
  key, hours slots and one plot without days. The oracle expects the 2019-20
  family row (11 days).
- **Local:** gh2003 data-free 10 passed; gh1831 plot + mixed-UPD publication
  12 passed.
- **Node:** all 48 `tests/*tanzania*` files plus
  `tests/test_feature_canonical_index.py`, `-n 6 --dist=loadfile`, pinned
  BLAS, warm private head root (`tzown-tests2-f499f1b/pytest.txt`): 906
  items, 903 passed, 3 skipped, 0 failed (8 min 32 s). The new file rerun
  with `-v -rs` on the node (`tzown-tests3-f499f1b`): 12 passed, both
  served-tier tests included, so neither is among the 3 skips.
- **Mutants** (`mutants.sh`; files restored to the committed digest afterwards):
  - **M1, drop the merge** (helper gets `AG_SEC_3A`; family assert removed;
    re-pinned so the pin is not what fails): 7 failed, among them
    `test_family_days_come_from_the_time_file` and all four 2019-20/2020-21
    `plot_labor` cells of the gh1831 publication test plus the mixed-UPD
    labor cell.
  - **M3, the base script:** 9 of 10 data-free tests fail.
  - **M2, the merge widened to the hours slots:** only the slot-count guard
    fails. The helper reads only `c/g/k` prefixes, so hours cannot reach
    `PersonDays`.
- `git diff --check af21638a8...HEAD`: clean.

### Re-run at head `c78cf8bd0` (2026-12-19)
- The eight `verify_2003_*`, `verify_3b`, `walk_counts` and
  `run_wave_script` scripts, re-run against the worktree with the private
  local root; outputs in `out/tz-owner-local/verify/*.txt`. Every figure in
  "#2003 plan verification" reproduces. The non-integer count is now taken
  over observed values only: 0 of 7,118 (the earlier print counted NaN
  slots and was not cited).
- The tests that read the edited documentation:
  `test_no_build_input_in_contents_org`, `test_pr_docs_lane`, `test_notes`,
  `test_cache_hash_invalidation`, `test_gh1281_derived_wave_config_error` and
  `test_docs_coverage_hook`, `-n 6 --dist=loadfile`, pinned BLAS
  (`verify/doc_readers_pytest.txt`): 101 passed.
- The dependency probe in the hash table above.

### Review round 1 on PR #2173 (2026-12-19)
The branch became PR #2173. The coordinator merged development `cefc5faa7`
into it (`3d37c21e7`) and added `454d17265` (the #2102 scope note in
`data_scheme.yml`). The independent review approved `454d17265` with
non-blocking findings; this lane fixed them:

| finding | commit | change |
|---|---|---|
| 2, 3, 4 | `efa01d10c` | 2019-20 wave script: compare all 36 shared non-key columns (was gates and IDs only); require the 3 gates and 30 ID slots in both files (was `assert shared`); refuse a listed worker without days in that slot. Tests for each, and `requires_s3` as the registered marker (the unit-tests failure on `454d17265`). gh1831 fixture: plot 17's listed members report zero days (served as a 0 family row), and the invented SDD files carry the 3 gates and 30 ID slots as released. Re-pinned. |
| 1 | `b79b75723` | `people_last7days.py` docstring matches the #2102 note; the per-round labor file is held for round 1 only among `2008-15/Data/NPS-R1..R4/` (round 2 of the review found round 4's held for the Extended Panel: `967fa8b4c`, below) |
| 5 | `80398936e` | 2020-21 `plot_labor.py` docstring; re-pinned |
| 7 | `85010fcea`, `9567fdef6` | "no agriculture source on disk" corrected in 3 `data_scheme.yml` comments and the `plot_labor`, `plot_inputs`, `plot_features`, `_hh_crop_sales` docstrings. The `crop_production.py` edit broke its `old_answer_compiler` digest (7 failures in `test_gh1831_tanzania_old_crop_answer.py`) and was restored byte for byte in `9567fdef6` |
| 6 | this commit | ledger |

Checked on the held files (`r2/verify_r2_facts.txt`, `r2/r1_seq_labels.txt`):
- The two files share 36 non-key columns; all agree on all 2,305 plots.
- 7,118 listed worker IDs, every one with days in the same slot.
- `2008-15/Data/NPS-R1/SEC_B_C_D_E1_F_G1_U.dta`: 16,709 rows, 66 `seq*`
  columns, among them 7-day work and hours items by their labels
  (`seq3`, `seq9`, `seq19`, `seq45`, `seq46_hr`). `NPS-R2..R4/` hold
  Sections A and B of the household questionnaire but no labor section.
  (Corrected in review round 2: round 4's labor section IS held, for the
  Extended Panel, in `2014-15-EXT/`; see that section.)
- All four rounds hold agriculture Sections 2A-7B under
  `2008-15/Data/NPS-R1..R4/`.

Mutants (`mutants_r2.py`, each re-pinned, against the gh2003 data-free
tier; `r2/mutants/`): gates not compared, null-key check dropped, gate/ID
requirement dropped, comparison narrowed back to gates and IDs, listed-worker
guard dropped, and that guard on slot 1 only: all 6 killed, each by the
case written for it. Files restored to the committed digest.

Hash probe (`r2/summary_r2.txt`), `cefc5faa7` against head `9567fdef6`:
27/559 `_table_cache_hash` and 162/2,345 `_input_hash`, all Tanzania;
0/45 btf; 0/169 fif. Positive control (no-op in `format_id`): 559 / 2,315
/ 45 / 100. The 162 (not 27) is the country `_/*.py` docstring edits,
which are inputs to every Tanzania wave; it is still one Tanzania re-warm.

Tests at head `9567fdef6` on n0041 (`-n 6 --dist=loadfile`, pinned BLAS,
private root; `tzown-tests5-9567fde/pytest.txt`): every `tests/*tanzania*.py`
file (gh2003, all gh1831 Tanzania files, the #905 and labor-singleton
files), `test_gh905_vectorised_min_count_sum.py`,
`test_tests_package_not_shadowed.py` and `test_feature_canonical_index.py`:
920 passed, 3 skipped (the canonical-index checks that need three warm caches of other countries), 0 failed, in 6 min 16 s; both gh2003 served-tier tests ran. The run at `85010fcea` before the
restore (`tzown-tests4-85010fc`) had 7 failures, all in
`test_gh1831_tanzania_old_crop_answer.py`.

Wider run at `3a4fefac9` (same code as `9567fdef6`; `tzown-tests6-wide-3a4fefa`,
list in `r2/wide_tests.txt`): the 48 `tests/*tanzania*.py` files, every
test file mentioning `plot_labor` or `people_last7days`, every
`test_gh1831_*` file, the six documentation readers,
`test_tests_package_not_shadowed.py`, `test_gh905_vectorised_min_count_sum.py`
and `test_feature_canonical_index.py`, 113 files: 3,039 passed, 30 skipped, 0 failed, in 15 min 52 s. No Tanzania test skipped: 15 need the Uganda replication directory, 5 read Uganda caches absent from this root, 9 are gh866 cells of other countries that are not warm, and 1 is the canonical-index check needing three warm caches.

Other checks this round:
- The real 2019-20 script at head on the held files
  (`r2/run_wave_script_head.txt`): passes every guard and serves 1,017
  family rows (605 households, 61,246 days) and 1,031 hired rows (608
  households, 8,517 days, 46,491,540 TSH), as before.
- Pins: no digest that any edited file had at `cefc5faa7` or `454d17265`
  appears in `lsms_library/`, `tests/` or `.github/`, apart from the two
  `data_scheme.yml` leaf pins re-pinned here; no test quotes the replaced
  text. `crop_production.py`'s pin is in `data_scheme.yml`
  (`old_answer_compiler`), which the first search missed; the commit
  message of `85010fcea` ("none of these files is pinned") is superseded by
  `9567fdef6`.
- "Held but not wired": no `*.py`, `*.yml` or `Makefile` under
  `Tanzania/` names `NPS-R1..R4` or an agriculture section file of those
  rounds, by literal or by format string, except the geovariables members.

Site Q (from the review, measured at base and `454d17265`; not re-measured
here, and this round changes no served value): Tanzania `plot_labor` has 0 reports at base and
head. The new 2019-20 family cell has p90 130, maximum 743 days (5.7x).

### Review round 2 on PR #2173 (2026-12-19): follow-up branch
The review approved `1a8a681d2` (the coordinator's merge of development
`422b30193` into the PR) with five non-blocking findings. They are fixed
on a new branch, `sweep/tanzania-followups-20261219`, cut from
`1a8a681d2`; the PR branch is untouched and nothing was merged.

| finding | commit | change |
|---|---|---|
| 4 | `903b08c90` | 2019-20 script comment and `CONTENTS.org`: `plotid_nps4` tells apart MOST plots whose gates and IDs match, not all; re-pinned the 2019-20 leaf (`113dae62…` -> `5df7bf1d…`) |
| 5 | `b61329a38` | four new refusal cases: `listed-weeder-without-days` (`ag3a_72g_1` blanked), `listed-harvester-without-days` (`ag3a_72j_1` listed in both files, no days), `id-blank-in-time-file`, `plot-label-blank-in-3a` |
| 1 | `967fa8b4c` | `people_last7days.py` docstring: the "no labor section" sentence is scoped to `2008-15/Data/NPS-R2..R4/`, and the Extended Panel's round-4 `hh_sec_e.DTA` is named with its items; one sentence under `CONTENTS.org`'s WB 3455 entry |
| 2 | `20d9d3102` | `data_scheme.yml` `plot_features` comment: held but not wired (was "lacks an ag source on disk") |
| 3 | `a87983cc4` | `CONTENTS.org` #2003 entry: records the stale 2008-15 sentence in the pinned country `crop_production.py`; the Cost sentence names every changed build input |
| ledger | this commit | this section; lines on the round-1 labor-file claim corrected |

Checked on the held files (`r3/verify_r3_facts.txt`, `r3/hh_sec_e_counts.txt`,
`r3/hh_sec_e_labels.txt`):
- `2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/hh_sec_e.DTA`:
  4,742 rows, 74 columns, 989 households (`y4_hhid`), all 989 a round-4
  `r_hhid` of `upd4_hh_a`. Non-missing: `hh_e08ab`, `hh_e08cd`, `hh_e08e`
  3,961 each; `hh_e32` 922; `hh_e50` 59; `hh_e64` 467; `hh_e66` 1,883.
  By the Stata labels (cut at 80 characters): `hh_e08*` are the 7-day
  activity questions; `hh_e32` and `hh_e50` are 7-day hours "in this job",
  the job being named by the items around them (`hh_e18` "the same wage
  job", `hh_e36` "other than the job just listed ... other wage
  employment", `hh_e38` "(second) job"); `hh_e64` (hours "as an unpaid
  family worker on ...") follows the check `hh_e63` "IS THE ANSWER TO
  QUESTION 8CD 'YES'?" (own non-farm business); `hh_e66` is hours on
  household agricultural activities. The round-4 questionnaire was not
  read, so "wage job" and "non-farm business" rest on the labels around
  the items. `(y4_hhid, indidy4)` is unique and non-null on all 4,742
  rows, so "members" is right.
- `2008-15/Data/NPS-R2..R4/` hold `HH_SEC_A` and `HH_SEC_B` only of the
  household questionnaire. `NPS-R1/` holds two household files, `SEC_A_T`
  and `SEC_B_C_D_E1_F_G1_U`, not the full set: the food section (K) is
  among those missing (corrected 2026-12-20, #2175 review finding 3).
- 2019-20 `plotid_nps4`: blank on 331 of the 1,031 plots with a gate or
  worker ID recorded (the other 1,274 of 2,305 have none); 279 of the
  1,031 share gates and IDs with another plot of their household; 59 plots
  in 27 households match on all 36 shared columns, `plotid_nps4` blank on
  all 59.
- For R-docs (corrected 2026-12-20, #2175 review findings 2 and 4; counts
  and labels read on the held files): a livestock roster is held for rounds
  1 and 2 only, R1 `NPS-R1/SEC_10A.dta` (28,641 rows, 36 of 39 labels about
  animals) and R2 `NPS-R2/AG_SEC10A.dta` (30,944 rows, 42 of 56); R1's
  `SEC_10B` is livestock by-products. "Section 10" in rounds 3 and 4 is not
  livestock: `NPS-R3/AG_SEC_10.dta` and `NPS-R4/ag_sec_10.dta` record what
  each crop was processed into ("What is the by-product produced from this
  crop?"), and none of their 22 labels is about animals. Round 4's livestock
  roster is held for the Extended Panel only, in
  `2014-15-EXT/.../lf_sec_02.DTA` (6,629 rows, 34 of 43 labels). No
  community-questionnaire file is held in any `2008-15/` round directory,
  but round 4's is held for the Extended Panel in `2014-15-EXT/`: eight
  `com_sec_*` files, `com_sec_cf.DTA` with 1,041 village prices on 2,184
  rows in 42 communities. The `data_scheme.yml` community note is true of
  the `2008-15/` folder only; it now says so.

Mutants (`mutants_r3.py`, each re-pinned; `r3/mutants/`), against the
gh2003 data-free tier at this head and at `1a8a681d2`:

| mutant | tests at head | tests at `1a8a681d2` |
|---|---|---|
| listed-worker guard on land preparation only | killed (weeder, harvester) | survives |
| guard on land preparation and weeding only | killed (harvester) | survives |
| a blank against a value counted as agreement | killed (both blank cases) | survives |
| the same, blank in `AG_SEC_3A` only | killed (`plot-label-blank-in-3a`) | survives |
| the same, blank in the time file only | killed (`id-blank-in-time-file`) | survives |

The script was restored to `5df7bf1d…` afterwards.

Hash probe (`r3/summary_r3.txt`; `git archive` trees, every country),
`1a8a681d2` against `a87983cc4`: 27/559 `_table_cache_hash` and 162/2,345
`_input_hash` (30 `None` on both sides), all Tanzania; 0/45 btf; 0/169 fif.
Positive control (no-op in `format_id`): 559 / 2,315 / 45 / 100. A second
Tanzania re-warm on top of #2173's; it would be one if both merged before
any re-warm.

Served values, cold (`r3/cold_compare.txt`): `plot_labor` and
`people_last7days` built in two fresh roots (L1 blobs hard-linked in, no
L2), base `git archive 1a8a681d2`, head `git archive a87983cc4`. Both are
frame-equal with equal `attrs`: `plot_labor` 9,644 rows (2019-20 2,048,
1,017 of them family; 2020-21 7,596), `people_last7days` 29,179 (5,587 /
23,592). The archived trees have no `.git`, so both builds took the
DVC-fallback aggregation route ("not a git repository"), the same on both
sides. No `*.parquet` was left in either tree.

Tests at `a87983cc4` (`r3/pytest.txt`, file list `r3/test_files.txt`):
72 files, namely the 48 `tests/*tanzania*.py`, every `test_gh1831_*`,
`test_gh905_*` (4) and `test_gh1960_*`, `test_tests_package_not_shadowed`,
`test_build_transform_hash` and the six documentation readers.
`-n 6 --dist=loadfile`, `LSMS_BUILD_WORKERS=1`, BLAS pinned, a fresh
private root under `/local/job43405246`: **1,133 passed, 0 skipped, 0
failed** in 7 min 18 s, both gh2003 served-tier tests included. Run from
a clone of the mirror at `a87983cc4` named `tzfu-clone-a87983c`.

The same list run in the worktree itself gave 1,097 passed, 13 failed, 23
errors (`r3/pytest_in_wt_tanzania_dir.txt`), and the failures are an
artefact of the worktree's directory name. All 36 are in four files
(`test_gh1045_tanzania_xwalk_household_clock`,
`test_gh1441_tanzania_district_code`, `test_gh1457_tanzania_multi_plot_sales`,
`test_gh1497_tanzania_original_fallback`), and every one is `import
tanzania` resolving to `/local/job43405246/wt/tanzania/__init__.py`. The
repo root and `tests/` both carry an `__init__.py`, so pytest's prepend
import mode puts the checkout's PARENT on `sys.path`, and a checkout
directory named `tanzania` is then a package that shadows the country
module. The four files run alone in the worktree give the same 36, with
36 error lines all naming the worktree's `tanzania` (`r3/wt_four_files.txt`),
and `test_gh1441` fails alone too (`r3/wt_gh1441_alone.txt`). Not fixed
here; noted for the coordinator.

---
### Phase 3 — verification
- `2019-20/_/plot_labor.py` merge and guards — OK (anchored on §2, §5): reuses
  the helper; no new estimator.
- Family `PersonDays` for 2019-20 — OK (§3): the 2020-21 rule, on the same
  variables (`ag3a_72c/g/k_N`, days per member and task); the two waves word
  the labels differently.
- `data_scheme.yml` pin and comment — OK (§2 gate); the make digest is unchanged.
- `tanzania.py` docstring — CONTRADICTION left in place by design (§6),
  recorded in `CONTENTS.org`.
- Documentation notes — OK (§4); no hash moved (measured).

---
## Draft PR body

**Title:** Tanzania: 2019-20 family plot labor from AG_SEC_3A_time; four documentation notes

- Resolves #2003. 2019-20 `plot_labor` merges the 30 family day slots of
  `AG_SEC_3A_time.dta` onto `AG_SEC_3A`, one-to-one on
  `(sdd_hhid, plotnum)`: +1,017 family rows (605 households, 61,246
  person-days), hired rows frame-equal, households with any labor
  219 -> 608. The build refuses a null, missing or repeated plot key, any
  disagreement in the 36 non-key columns the files share, a file without
  the 3 task gates and 30 worker-ID slots, anything but 30 day slots, a
  day slot already in `AG_SEC_3A`, a listed worker without days in that
  slot, and a result with no family row; none fires on the held files.
  The content hash tracks the new source (its sidecar md5 moves exactly
  this wave's and Tanzania's `plot_labor` hashes); the Makefile's wave rule
  lists no prerequisites, as before. Short-rains 3B is left out, and the
  family-day sum is an unregistered construction like 2020-21's and the
  hired sums (residuals). Two stale docstrings stay because their files
  are pinned: `plot_labor_for_wave` in `tanzania.py` (the #905 tests) and
  the 2008-15 sentence in the country `crop_production.py`
  (`old_answer_compiler`).
- Site Q's `plot_labor` screen (#1960), merged after the lane's base,
  reports nothing for Tanzania at base or head; the 2019-20 family cell has
  p90 130 and maximum 743 days (5.7x).
- Addresses #449. Corrects the stale 2026-12-08 note: the #2097 key check, not
  equal counts, links the two unmatched W3 geovariables keys to the guide's
  corrections. The issue stays open for the W1 GPS universe and the UPD/W2
  provenance.
- Addresses #2098. Records the R2 geovariables year conflict (July 2011 vs July
  2009 on identical values, 3,917 households). The fields are not served.
  Verifying the intended reference period from the producer's construction
  notes remains open.
- Addresses #2105. Records the Extended weight comparison (42 differ, 2
  missing, Refresh control exact). It awaits the ruling on which weight
  `sample()` serves.
- Addresses #2113. Records the Section 1 person-key counts (10/2/7). The rest
  folds into the 2008-15 wiring decision.

Measured cold in private roots, base `af21638a8` against the #2003 commit
(the review re-measured against `cefc5faa7`):
- Every other Tanzania table is frame-equal, `food_*` and
  `household_characteristics` included; Tanzania has no `nutrition`.
- Hashes, `cefc5faa7` against head: 27/559 `_table_cache_hash` and
  162/2,345 `_input_hash`, all Tanzania; 0 btf, 0 fif. The 162 come from
  docstring corrections in country `_/*.py` files; positive control in the
  ledger.

Cost: one Tanzania re-warm.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

## Draft PR body, follow-up branch `sweep/tanzania-followups-20261219`

**Title:** Tanzania: review round 2 follow-ups to PR #2173 (comments, docstrings, tests)

Follows PR #2173, whose round-2 review approved `1a8a681d2` with five
non-blocking findings. This branch starts at `1a8a681d2`, so open it after
#2173 merges. It closes nothing.

- Refs #2102. `people_last7days.py` now names the round-4 labour file
  held for the Extended Panel,
  `2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/hh_sec_e.DTA`:
  4,742 members of 989 households, all of them round-4 households of the
  UPD; the 7-day activity items have 3,961 answers each, and the 7-day hours
  items 922 (wage job), 59 (second wage job), 467 (unpaid family worker)
  and 1,883 (household agriculture). "No labor section" now applies to
  `2008-15/Data/NPS-R2..R4/` only. `CONTENTS.org`'s WB 3455 entry names the
  file as well. Whether it can check or fill round 4 is not assessed.
- Refs #2003:
  - The 2019-20 `plot_labor.py` comment and `CONTENTS.org` now say
    `plotid_nps4` tells apart most plots whose gates and IDs match, not
    all. It is blank on 331 of the 1,031 plots with a gate or ID, and 59
    plots in 27 households match on all 36 shared columns. The script's
    leaf digest is re-pinned.
  - Four new refusal cases: a listed weeder without days, a listed
    harvester without days, and a blank against a value in a shared
    column, once in each file. Each kills a mutant that survives the tests
    at `1a8a681d2`.
  - The `data_scheme.yml` `plot_features` comment now says 2008-15's
    agriculture sections are held but not wired.
  - The `CONTENTS.org` #2003 entry records the stale 2008-15 sentence in
    the pinned country `crop_production.py`, and its Cost sentence names
    every changed build input.
- Still stale and listed in the ledger (R-docs):
  - `plot_labor_for_wave` in `tanzania.py` and the 2008-15 sentence in
    `crop_production.py`, both digest-pinned;
  - `livestock.py`'s docstring and the livestock comment in
    `categorical_mapping.org`. Rounds 1 and 2 hold a livestock roster in
    `2008-15/`; rounds 3 and 4 do not (their Section 10 is crop
    by-products; corrected 2026-12-20, #2175 review finding 2).

Measured, `1a8a681d2` against head:
- `plot_labor` and `people_last7days` are frame-equal cold, `attrs`
  included (9,644 and 29,179 rows).
- Hashes: 27/559 `_table_cache_hash` and 162/2,345 `_input_hash`, all
  Tanzania; 0 btf, 0 fif. The positive control gives 559 / 2,315 / 45 /
  100.
- Tests: 72 files, 1,133 passed, none skipped or failed.

Cost: one Tanzania re-warm. If this merges before #2173's re-warm, it
adds nothing.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

## Draft residuals

**R-2003, new, narrow.** Title: "Tanzania 2019-20: short-rains family days in
AG_SEC_3B_time.dta". Body: the SDD release also holds `AG_SEC_3B_time.dta`,
with 30 day slots holding 1,126 observed day values. 1,106 have a roster ID
in the same slot and 20 do not, and 105 roster IDs have no days. Gates `ag3b_72a/e/i` are answered on
212 plots. `plot_labor` serves long rains only in both modern waves (#2003),
and serving a second season needs a season level or a ruling to sum.
Adjudicate the 20 ID-less days first.

**R-2003b, new (corpus-wide).** Title: "Register the plot_labor
person-day sums as derivations". The family and hired `PersonDays` of both
modern Tanzania waves are sums over members, tasks and genders with no
`Derivation` key; no country registers `plot_labor` sums. Per CLAUDE.md
("once the mechanism exists an unregistered derivation is a defect"),
register one framework entry per rule and stamp it in the wave scripts.
Cost: one re-warm per country that adopts it.

**R-docs, fold into the next re-pin.** Stale sentences left in pinned or
unverified files: `plot_labor_for_wave`'s docstring and closing comment in
`tanzania.py` (2019-20 "records no days"; pinned by the #905 tests); the
country `crop_production.py` docstring ("2008-15 has no agriculture source
on disk"; pinned as `old_answer_compiler`); `livestock.py`'s docstring
("no livestock source file on disk"; not pinned; rounds 1 and 2 hold a
livestock roster, rounds 3 and 4 do not, their Section 10 being crop
by-products, corrected 2026-12-20); and the comment in
`Tanzania/_/categorical_mapping.org` above the livestock table, which says
the `SEC_10A` (2008-09) and `AG_SEC10A` (2010-11) rosters' `.dta` "is not
present" -- both are held (`NPS-R1/SEC_10A.dta`, `NPS-R2/AG_SEC10A.dta`).
That `.org` is a build input of every Tanzania table, so correct it in a
change that already re-warms Tanzania. (The `data_scheme.yml`
`plot_features` comment the review's round 2 found is fixed, `20d9d3102`;
the `data_scheme.yml` community note is true of the `2008-15/` folder
only: round 4's community questionnaire is held for the Extended Panel in
`2014-15-EXT/`.)

**Done 2026-12-20** (branch `sweep/labor-gate-20261220`, ledger
`labor-gate-20261220.md`): `plot_labor_for_wave`'s docstring and closing
comment (re-pinned there through a reviewed inverse), `livestock.py`'s
docstring, the `categorical_mapping.org` livestock comment, and the
`data_scheme.yml` livestock and community comments. The country
`crop_production.py` sentence (pinned as `old_answer_compiler`) is still
stale.

**R-449, narrow the existing issue.** Strike the W3-key bullet; it is
answered by the #2097 cover check, and `CONTENTS.org` was corrected
2026-12-18. Keep:
1. the W1 GPS-visited plot universe behind `Plot.Geovariables_Y1_revised2`;
2. the UPD input manifest and `r_hhid` construction;
3. the release relationship of the `TZY2.*` W2 pair;
4. the maintainer question of whether the bridge should apply the two
   documented W3 corrections (triage recommends no).

**R-2098, narrow the existing issue.** The conflict is recorded
(`CONTENTS.org`, 2026-12-18) and no served value depends on it. Keep open
only for: verify the intended reference period of `crops04`-`crops09` /
`hh_clim04`-`hh_clim09` from the producer's construction notes or a WB/NBS
answer, before any survey year is assigned or a dated weather feature is
served.

**R-2105, narrow the existing issue to the ruling.** "For the 989 Extended
households in 2014-15, which weight does `sample()` serve?" The options are
(a) keep the UPD weights, (b) fill the 2 gaps from `y4_weights`, or (c) replace
all 989 with the Extended release's. Triage recommends (a). Any (b) or (c)
rule must be a registered derivation tested against the 3,352 Refresh
controls, and a `sample.py` edit re-warms every Tanzania hash.

**R-2113, split.** Title: "(fold into the 2008-15 wiring decision) preserve
off-roster agriculture rows; producer explanation optional". Body as in
triage. The unexplained cases:
- R1: 12 off-cover households (25 5B rows, 2 with positive quantity and
  value);
- R3: 6 FILTERS households absent from both covers;
- Section 1 person keys unmatched 10/2/7 (R1/R2/R3);
- R1: one 3B plot outside both rosters, and 3 4B crop plots without 3B.

A served table must keep these rows and leave household or worker
characteristics missing. The cause needs NBS construction records.

## Not done by this lane
- **No GitHub writes.** The #449 issue body still carries the W3-key bullet
  (R-449 drafts striking it). The verbs, the PR body and every residual
  above are drafts for the coordinator.
- **Producer-side asks.** #2098 (construction notes for the reference
  period), #2105 (release-specific adjustments and the estimand of each
  weight) and #2113 (construction records for the off-roster keys) need
  NBS/WB documents the repo does not hold; nothing here contacted the
  producer.
- **Pinned or unverified docstrings** left stale: `tanzania.py`,
  `crop_production.py`, `livestock.py` (R-docs).
- **3B short rains** not served (R-2003).
- **Derivation registration** of the person-day sums (R-2003b).
- **#2102**: bundled by the coordinator (`454d17265`); wiring the 2008-15
  rounds is not assessed, nor whether the Extended Panel's round-4
  `hh_sec_e.DTA` can check or fill round 4.
- **The worktree-name shadowing** of `import tanzania` under pytest
  (review round 2 section) is reported, not fixed.

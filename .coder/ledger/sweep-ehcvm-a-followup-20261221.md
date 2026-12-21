# Prior-Art Ledger — sweep-ehcvm-a-followup-20261221 (review follow-ups to PR #2205)

> Per-task ledger. Inherits `STANDING.md` and the lane ledger
> `.coder/ledger/sweep-ehcvm-a-20261220.md` (§1–§5 there still hold); cites
> `CLAUDE.md` rather than re-copying it.

**Search tier used:** ripgrep + git (floor). The gitnexus MCP server did not
connect this session, so every blast-radius claim below comes from `rg`.

**Base:** `b85278367` (the coordinator's update merge of PR #2205 with
`development`). **Branch:** `sweep/ehcvm-a-followup-20261221`.
**Owner:** Sue (EHCVM-A owner). **Compute:** node job 43595150 (n0228), at
most 8 CPUs / 32G, a private `LSMS_DATA_DIR` per step and per pytest.

## §1 Task, restated

The independent review of PR #2205 at `b95f77bdb` (dispatch `39f6643f`,
`evidence/review.md`) approved it and listed follow-ups. The coordinator
assigned these to this branch on 2026-12-21:

- **F1**: correct the two counts in Côte d'Ivoire's tier-B evidence
  (`CotedIvoire/_/missing_codes.yml`, `CONTENTS.org`).
- **F2**: add a delivered-data test (`requires_s3`) of Mali EHCVM `plot_labor`
  per wave.
- **F6**: make the GH #2083 hook raise a dedicated `Exception` subclass, so
  `_market_lookup` cannot swallow it.
- **F5**: draft a residual issue for the stale Mali crop script pin. Draft
  only.
- **Input-partial line**: place the line PR #2223 drafted for Côte d'Ivoire's
  `CONTENTS.org`, with the served-level figures and one reconciling sentence.
- **#2079 caveat**: leave it, and note it here (below).

The review's F3, F4, F7 and F8 are body-level points. The coordinator has
already fixed F3, F4 and F7 in the PR description. F3 also bears on
`CONTENTS.org` and is corrected there, with the input-partial line. F8 is not
taken here (§6).

## §2 Existing machinery

| symbol | path:line | what it does | reuse / extend / new |
|---|---|---|---|
| `IdWalkError`, `EmcSampleError`, `SplitOffClusterError`, `OriginEaError` | `local_tools.py:4913`, `Burkina_Faso/2014/_/mapping.py:52`, `Tanzania/2019-20/_/mapping.py:16`, `Uganda/_/uganda.py:601` | a refusal that subclasses `Exception` directly, so no builtin-catching handler reads it as absence | convention followed (`ClusterGpsError`, defined in each wave's `mapping.py`, as Burkina and Tanzania define theirs) |
| `Country._market_lookup` | `country.py:4413`, catch at `:4448` | skips a wave whose `cluster_features` raises `FileNotFoundError` / `KeyError` / `ValueError`, with a `RuntimeWarning` | read only; the hook no longer raises a `ValueError` |
| `Country._valuation_geo` | `country.py:4639`, catch at `:4675` | catches every exception from `cluster_features` and degrades to the `v` and national rungs with a `ValuationLadderWarning` | unchanged (documented degrade, CLAUDE.md "Purchase-gap valuation") |
| `_parallel_waves.relay` | `_parallel_waves.py:579` | an exception that does not unpickle in the parent arrives as `errors.WaveWorkerError` (an `Exception`) | why `ClusterGpsError` needs no `__reduce__` |
| `requires_s3` | `tests/conftest.py:119` | marks a test that builds real data | used for F2 |
| `_MALI_CROP_MAKE_SCRIPT_DIGESTS`, `_ETHIOPIA_CROP_MAKE_SCRIPT_DIGESTS` | `country.py:13762`, `:13840` | sha256 of each reviewed `crop_production.py`; the strict four-Wave Make route admits only those scripts | F5 (draft only) |

## §4 Country idiosyncrasies that bear on the items

- **Côte d'Ivoire 2018-19 (`CONTENTS.org`, GH #1235):** 350 is not a code in the
  instrument (CAPI `self>0` only). The evidence that it is not a quantity is
  the unit and purchase columns of the same lines. The purchase unit
  `s16bq09b` and the used unit `s16bq03b` are separate questions, so "in
  kilograms" has to say which. F1 is exactly that slip.
- **Mali EHCVM GPS (`Mali/_/CONTENTS.org`, GH #2083):** the coordinates are
  read with value labels, so after the GH #1983 decode they are numbers and NA
  in an `object` column. Each wave's `mapping.py` is loaded by path, so a class
  defined there is a different class in each wave, and it does not pickle
  across parallel workers.
- **Mali EHCVM `plot_labor` (GH #2009):** each wave is its own script
  (`2018-19/_/plot_labor.py`, `2021-22/_/plot_labor.py`), and the framework's
  `t` filter drops rows labelled with another wave without a warning. That is
  why the review's mutant served 2021-22 empty.
- **Mali crop strict Make route:** the route admits only the four wave scripts
  and the compiler whose sha256 it pins. 2017-18's script was edited in
  `048511caa` (GH #1436, ruling R39 a, 2026-12-11) without renewing its pin.

## §6 Open questions for the human

None of the coordinator's items needed a ruling.

- **F5 is drafted, not fixed.** Renewing the Mali 2017-18 pin is a pure
  digest change. But the pin certifies that a reviewer checked the script
  against the route. Nobody has checked `048511caa` against it, so the draft
  asks for that check.
- **F8 is not taken** (nits; the coordinator did not assign them):
  - Mali `CONTENTS.org:2640` (#2081) still leaves the physical bound "to the
    maintainer"; ruling Q4 (no change) is not recorded there.
  - `CONTENTS.org:1657` cites §6 Q2 without its ruling.
  - `AGENTS.md:633` lists the tier-B countries without Côte d'Ivoire.
  - `b < a` is quoted as "39-61%"; over all answered cells it is 50% (2018-19)
    and 60% (2021-22).

  Each is a docs-only edit. The two Mali lines are this lane's file if wanted.

## #2079 caveat (left as is)

`Mali/_/CONTENTS.org`, "2026-12-20 -- a direct Wave read can serve a pre-#2076
parquet (GH #2079)", tells users to read through `Country` or clear the cache
before using a Wave read. PR #2225 (cache lane) resolves #2079: a script-path
Wave read refuses, and rebuilds, a parquet without the parent's stamp. Once
#2225 lands, the caveat is stale. Per the coordinator it stays until then. Its
body names the same follow-up for Niger's entry. After #2225 merges, the fix is
a dated note under the entry ("resolved by #2225: a direct Wave read now
rebuilds such a parquet"), not a deletion.

## Measurements

All on node job 43595150 (n0228). Each step has its own private
`LSMS_DATA_DIR`, `DVC_SITE_CACHE_DIR` and `LSMS_ISSUES_LOG` (wrapper
`scripts-ehcvma/efu_run.sh`). Scripts are in
`/global/scratch/users/ligon/tmp/sue-compute/scripts-ehcvma/` (`efu_*`).
Outputs are in `/global/scratch/users/ligon/tmp/sue-compute/out/efu-*`.

### F1: the tier-B evidence counts (step `efu-a`, `efu_f1.py`, raw file, native read)

Unit codes, read off the labelled file: `s16bq03b` = 2 and `s16bq09b` = 2 are
both `Kilogramme` (5,400 and 3,222 lines).

| lines bought (`s16bq08` = 1) | count | bought / used, p10 … p90 |
|---|---:|---|
| purchase unit kg, not 350 | 790 | 1.0 at every decile |
| **both units kg, not 350** | **653** | 1.0 at every decile |
| purchase unit kg, 350 | 2,432 | 0.0057, 0.0114, 0.0229, 0.0571, 0.1429, 0.1429, 0.2857, 0.4286, 0.7143 |
| **both units kg, 350** | **2,431** | the same |

So the committed 790 / 2,432 filtered the purchase unit only. The ratios the
evidence quotes were computed with both filters (`civ350.py`), so they are
unchanged. The other figures in the locator and the bullet recount as written:

- 4,444 lines are 350, 4,442 of them `Kilogramme` and 2 `Litre`;
- 454 herbicide and 174 pesticide lines;
- 2,515 bought 350 lines, 42 of them bought exactly 350;
- the commonest amounts bought are 50, 100, 2, 150 and 1.

### F3 (served level) for the CONTENTS line (steps `efu-a`, `efu-a2`; `efu_f3.py`, `efu_f3b.py` on the `ea-q6-ba` before/after frames)

| set | households | lower total | lose row | unchanged | never had a row |
|---|---:|---:|---:|---:|---:|
| seed, some lines 350 | 115 | 99 | 16 | 0 | 0 |
| seed, all lines 350 | 936 | 0 | 936 | 0 | 0 |
| nitrogen inputs, some lines 350 | 402 | 312 | 67 | 19 | 4 |
| nitrogen inputs, all lines 350 | 977 | 0 | 872 | 0 | 105 |

- **The 16 seed households:** every other seed line they report is `Charrette` (16 lines), which has no kilograms.
- **The 19 unchanged nitrogen households:** their 350 lines are organic manure (13), compost (7) and `Phosphate` (1), none of which `nitrogen_kg` counts.
- **The 4 with no row:** their 350 lines are compost and their other lines manure.

Reconciliation with the input-partial lane's record (PR #2223): its 100 seed partial households are 99 + 1 that was already partial at base, and its 398 nitrogen partial households are 312 + 19 + 67 that were partial at base. Its ledger bridges the same sets ("Côte d'Ivoire 2018-19: reproducing 115 / 402").

### F6: one 2018-19 latitude replaced by text through the real reader (`efu_gps.py`; base step `efu-gps-b` at `b85278367`, head step `efu-gps-h` at `1ca619a01` + the F6 patch)

| call | base | head |
|---|---|---|
| `Country('Mali')['2018-19'].cluster_features()` | raises `ValueError` | raises `ClusterGpsError` |
| `Country('Mali').cluster_features()` | raises `ValueError` | raises `ClusterGpsError` |
| `cluster_features(waves=['2018-19'])` | raises `ValueError` | raises `ClusterGpsError` |
| `cluster_features(waves=['2021-22'])` (control; the 2018-19 cover is not read) | 513 rows | 513 rows |
| **`food_security(waves=['2018-19'], market='Region')`** | **6,596 rows, all `m` NA**, `RuntimeWarning` + `NullIndexKeyWarning` | **raises `ClusterGpsError`** |
| `food_expenditures(waves=['2018-19'], valuation='purchase_gap_median')` | 124,545 rows, `ValuationLadderWarning` (names `ValueError`) | the same, warning names `ClusterGpsError` (`_valuation_geo` catches every exception; documented) |
| `Feature('cluster_features')(['Mali'])` | 0 rows, Mali dropped with `UserWarning` | the same (documented) |

`ClusterGpsError.__mro__[1:]` is `Exception, BaseException, object`.

### F2: the delivered table (step `efu-f2t`, cold, `1ca619a01` + the test)

`Country('Mali').plot_labor()`, EHCVM waves:

| wave | source | rows | households | PersonDays | Wage (FCFA) |
|---|---|---:|---:|---:|---:|
| 2018-19 | family | 7,003 | 3,057 | 625,376 | NA |
| 2018-19 | hired | 4,567 | 2,390 | 369,759 | 103,035,575 |
| 2021-22 | family | 6,343 | 2,691 | 568,549 | NA |
| 2021-22 | hired | 3,495 | 1,965 | 219,333 | 77,741,780 |

These equal the review's recount from raw s16a. Each one-wave request equals
its slice (11,570 and 9,838 rows).

## Draft residual issue (F5; draft only, not filed)

> **Strict-Make crop routes: two script pins went stale; pin them with one test**
>
> `country._MALI_CROP_MAKE_SCRIPT_DIGESTS` and `_ETHIOPIA_CROP_MAKE_SCRIPT_DIGESTS` hold the sha256 of each `crop_production.py` that the strict four-Wave (Mali) and five-Wave (Ethiopia) Make routes admit (`country.py:13762`, `:13840`; `cached_file_hash` is the file's sha256). `_mali_crop_month_make_ownership` refuses the route when any script differs from its pin, and the strict date gate then raises. Two pins no longer match their scripts:
>
> | pin | pinned | file now | went stale in |
> |---|---|---|---|
> | Mali `2017-18` | `d4aab37b…f8146f` (the script at `048511caa^`) | `3c313b13…52d6db` | `048511caa`, 2026-12-11: GH #1436, ruling R39 (a), `s7fq13b` served as `condition_native` |
> | Ethiopia `2011-12` | `d4c383c4…c58b` | `d2cd0cc0…f866` | `ce053d940`, 2026-12-09: GH #1570 part A (§12 Q3 harvest rows) |
>
> Neither commit touched `country.py`, and every `sweep/*` branch carries both stale values (checked 2026-12-21). The other nine pins match.
>
> **Effect, Mali, measured.** Cold in private roots, under `LSMS_BUILD_BACKEND=make LSMS_DATE_STRICT=1`, `Country('Mali').crop_production()` raises `DatetimeParseError: Mali/crop_production: strict Make requires the reviewed four-Wave route.` It does so at `04325397a` and at PR #2205's head (review of PR #2205, F5), and at `9ba894cbe` (step `efu-f5`, `scripts-ehcvma/efu_f5.py`). **The pin is the cause:** the same call with only the 2017-18 pin renewed (`pf5renew.patch`, step `efu-f5r`) does not raise and serves 50,752 rows, the row count of the default backend's build. The frame itself was not compared. **Ethiopia: by digest only; its route was not run.**
>
> **Why nothing caught it.** `test_crop_make_pin_matches_the_makefile` (`tests/test_gh2009_mali_ehcvm_plot_labor.py`) checks `_MALI_CROP_MAKE_DIGEST` against the Makefile, not the script pins. No test reads either script dict. Its docstring's failure ("a stale pin silently disowns the route") was already true through the other pin.
>
> **The test (one assertion per dict; fails today on exactly the two rows above):**
> ```python
> @pytest.mark.parametrize('name, pins', [('Mali', country._MALI_CROP_MAKE_SCRIPT_DIGESTS),
>                                          ('Ethiopia', country._ETHIOPIA_CROP_MAKE_SCRIPT_DIGESTS)])
> def test_every_crop_script_pin_matches_its_script(name, pins):
>     assert {w: cached_file_hash(countries_root() / name / w / '_' / 'crop_production.py') for w in pins} == pins
> ```
>
> **Fix.** Renew the two pins (`3c313b13c0ad0ef2a95d02558cadf7be5380930fb7b72ca6f5c53789fd52d6db`, `d2cd0cc0e0b1bd4740879bdb4c3f913bc88bf3f0a89c6ffc43ca36c106daf866`) and land the test with them. The renewal needs one reviewed reason per pin: that the script diff since the pinned version (`048511caa` for Mali; `ce053d940` and `2a7ab3c8c` for Ethiopia) leaves what the route certifies, the crop-month date receipts, unchanged. Mali's diff adds a harvest-state fold and reads one more column of `eaci17_s7fp2.dta`; a grep of its +/- lines for `month`, `date`, `s7fq12` and `s11c` finds nothing, which is what was checked, not a review. Cache: the pins are in every table's build fingerprint until PR #2225 (G9 Q2) takes the reviewed Make digests out of it. After #2225 a renewal moves no hash; before it, it is a corpus-wide re-warm. So land it after #2225.

## Commits, one per item

| commit | item | files | hashes moved (vs the commit before) |
|---|---|---|---|
| `93794bd9a` | F1 (issue 1235) | `CotedIvoire/_/missing_codes.yml`, `CotedIvoire/_/CONTENTS.org`, the lane ledger §6 Q6 | Côte d'Ivoire only: 21 of 559 tables, 126 of 2,345 wave hashes, 0 of 45 btf, 0 of 38 fwimp |
| `1ca619a01` | F3 at the served level + the PR #2223 line (issue 1235) | `CotedIvoire/_/CONTENTS.org` | 0 (measured together with `9f50623dc`) |
| `9f50623dc` | F2 (issue 2009) | `tests/test_gh2009_mali_ehcvm_plot_labor.py` | 0 of 559 / 2,345 / 45 / 38 |
| `9ba894cbe` | F6 (issue 2083) | both Mali EHCVM `mapping.py`, `tests/test_gh2083_mali_wave_gps.py`, `Mali/_/CONTENTS.org` | Mali only: 24 of 559 tables, 48 of 2,345 wave hashes (24 each in 2018-19 and 2021-22; Mali's other 48 do not move), 0 of 45 btf, 0 of 38 fwimp |
| (this ledger) | — | `.coder/ledger/sweep-ehcvm-a-followup-20261221.md` | 0 |

## Cache

Hash probes (`hashprobe.py`, every `Country._table_cache_hash`,
`Wave._input_hash`, `build_transforms_fingerprint` and
`framework_imports_fingerprint` in the corpus) at `b85278367` (`efu-hash-base`),
`93794bd9a` (`efu-hash-f1`), `9f50623dc` (`efu-hash-f2`) and `9ba894cbe`
(`efu-hash-h`):

| | tables | wave hashes | btf | fwimp |
|---|---:|---:|---:|---:|
| base -> head | 45 of 559 (Côte d'Ivoire 21, Mali 24) | 174 of 2,345 (Côte d'Ivoire 126, Mali 48) | 0 of 45 | 0 of 38 |

Each commit moves only what its own files predict. F1 is the positive control:
`missing_codes.yml` is hashed by name into every wave of the country. Each
Mali EHCVM `mapping.py` is in the `binp:` part of every table of its own wave.
`Country._table_cache_hash` folds every wave, so all 24 Mali tables move, but
only the 48 wave hashes of 2018-19 and 2021-22 do. That is one re-warm each for
Côte d'Ivoire and Mali. The coordinator has the Côte d'Ivoire re-warm in the
release re-warm; Mali's goes with it.

## Frames (cold, private roots, every table, all waves; `measure.py`, compared by `efu_cmp.py`: `assert_frame_equal(check_exact=True)` plus `attrs ==`)

| | base `b85278367` | head | result |
|---|---|---|---|
| Côte d'Ivoire | `efu-base-civ` | `efu-f1-civ` (`93794bd9a`; later commits touch no Côte d'Ivoire input) | **21 of 21 tables identical**, frame and attrs (so the evidence locator reaches no served `attrs`) |
| Mali | `efu-base-ml` | `efu-f6-ml` (`9f50623dc` + the F6 diff, the content of `9ba894cbe`) | **23 of 23 frame tables identical**, frame and attrs. The 24th hashed table is `panel_ids`, a dict property, not a frame; the commits do not touch `_/panel_ids.json` |

## Tests and mutants

All runs were cold, with a private `LSMS_DATA_DIR`, BLAS pinned and `LSMS_BUILD_WORKERS=1`.

- **Targeted suite at `9ba894cbe`** (`efu_tests.sh`, `-n 3 --dist=loadfile`, step `efu-tests`): **1,628 passed, 3 skipped, 0 failed** (985 s). Files:
  - the three edited test files;
  - `test_missing_codes`, `test_gh1983_review_fixes`, `test_failure_is_not_absence`, `test_build_transform_hash`, `test_categorical_key_resolver`, `test_add_market_index_keeps_unlabelled`;
  - `test_mali_plot_labor_source`, `test_gh1960_plot_labor_site_q`, `test_gh1287_mali_actual_declarations`, `test_gh1494_mali_eaci_namespace`, `test_gh1983_mali_food_quantities`, `test_gh1983_mali_food_live`;
  - `test_gh1904_civ_legacy_food_expenditures`, `test_civ_2021_wave`, `test_cotedivoire_plot_inputs_unit_sentinel`, `test_ehcvm_plot_inputs_identity`;
  - `test_1696_dap_catchall_nitrogen`, `test_867_nitrogen_content`, `test_derivations`, `test_schema_consistency`, `test_docs_coverage_hook`, `test_api_discoverability`.

  The 3 skips are warm-only Ethiopia and Malawi checks in `test_867_nitrogen_content` (another lane's countries).
- **F6 (`efu-f6t`):** `test_gh2083_mali_wave_gps.py`: 7 passed at head. Five mutants of the hook:

  | mutant | result |
  |---|---|
  | `ValueError` in both waves | 4 failed |
  | `ValueError` in 2021-22 only | 2 failed |
  | `RuntimeError` in 2018-19 | 2 failed |
  | coerce to NA in 2018-19 | 2 failed |
  | a bare `ValueError` raise in 2018-19 | 2 failed |

  Each kills the refusal test and the `_market_lookup` test of its wave. Under the `ValueError` mutants the `_market_lookup` test fails with "DID NOT RAISE": the wave is skipped, which is the review's finding.
- **F2 (`efu-f2t`):** `test_gh2009_mali_ehcvm_plot_labor.py` at `1ca619a01` + the test: **9 passed, 0 skipped** (223 s). The review's mutant, line 18 → `'2018-19'`, makes `test_delivered_ehcvm_plot_labor[2021-22]` fail ("2021-22: no rows served") and `test_a_one_wave_request_serves_its_slice[2021-22]` fail (0 rows, not 9,838). The 2018-19 cases pass, as they should.
- **F5 (`efu-f5`, `efu-f5r`):** the one-line pin test fails today on exactly Mali 2017-18 and Ethiopia 2011-12. Strict Make raises at head and serves 50,752 rows with the Mali pin renewed. Neither change is committed.


## merge-tree (`git merge-tree --write-tree <branch> HEAD`, every `refs/heads/sweep/*`, run 2026-12-21 at `9ba894cbe` + this ledger)

| branch | tip | result |
|---|---|---|
| `sweep/a5-sale-screen-20261220` | `e43ea2f1a` | clean |
| `sweep/cache-20261220` | `63ec2458c` | clean |
| `sweep/calendar-20261220` | `2b3774cba` | clean |
| `sweep/ehcvm-a-20261220` | `b95f77bdb` | clean |
| `sweep/ehcvm-b-20261220` | `b1a72eac7` | clean |
| `sweep/ehcvm-b-main-20261221` | `028757d9f` | clean |
| `sweep/ehcvm-shocks-20261218` | `54107d7af` | clean |
| `sweep/ethiopia-2192-20261220` | `8104131fa` | clean |
| `sweep/ethiopia-kg-20261221` | `e3fdd3fc2` | clean |
| `sweep/followups-20261219` | `9667ebb97` | conflict (also at base `b85278367`): AGENTS.md docs/api/metrology.md docs/guide/metrology.md lsms_library/countries/Uganda/_/CONTENTS.org tests/test_metrology_reader.py |
| `sweep/followups-pr-20261219` | `6024393cc` | clean |
| `sweep/framework-20261220` | `1a3acc70e` | clean |
| `sweep/framework-g123-20261220` | `5569ab5b8` | clean |
| `sweep/framework-g13-fix-20261221` | `ddb4944b7` | clean |
| `sweep/input-partial-20261220` | `240152ae3` | clean |
| `sweep/labor-gate-20261220` | `286a323c0` | clean |
| `sweep/malawi-ethiopia-20261220` | `0d47d3c40` | clean |
| `sweep/merge-queue-20261221` | `2772e8a67` | clean |
| `sweep/metrology-20261218` | `81cbbfb08` | clean |
| `sweep/mwe-followup-20261220` | `c88401677` | clean |
| `sweep/nigeria-niger-20261220` | `ef887cb04` | clean |
| `sweep/notes-20261218` | `881cc6f27` | clean |
| `sweep/review-followups-20261219` | `d1ee0edca` | conflict (also at base `b85278367`): AGENTS.md docs/api/metrology.md docs/guide/metrology.md lsms_library/countries/Uganda/_/CONTENTS.org tests/test_metrology_reader.py |
| `sweep/tanzania-20261218` | `13a19f0f5` | clean |
| `sweep/tanzania-followups-20261219` | `f4e2af1f4` | clean |
| `sweep/trivial-20261221` | `2772e8a67` | clean |
| `sweep/uganda-20261218` | `26a357fdb` | clean |
| `sweep/uganda-rulings-20261220` | `25c414970` | clean |
| `sweep/uganda-u15-20261220` | `753004c2c` | clean |

Both conflicts are in files this branch does not touch. Both are also present
when merging `b85278367` itself, so they come from the development merge, not
from these commits. `sweep/input-partial-20261220` moved to `240152ae3` after
the coordinator's message (PR #2223 review round 1). Its draft line for this
file is unchanged, figures included (ledger line 633: 100 / 1,003, 398 / 1,166,
18 / 51, 236 / 240).

## Not done

- F5 is drafted only (above), not fixed.
- F8: the review's docs nits, listed in §6.
- The #2079 caveat stays until PR #2225 lands.
- Nothing pushed. The post-commit hook published each commit to the shared
  mirror only; nothing went to GitHub.

## Draft PR body (refs only, no closing keywords)

> **EHCVM-A: follow-ups to the review of PR #2205**
>
> Branch `sweep/ehcvm-a-followup-20261221`, based on `b85278367` (PR #2205's update merge). Ledger: `.coder/ledger/sweep-ehcvm-a-followup-20261221.md`. Review: dispatch `39f6643f`, `evidence/review.md`.
>
> - **F1, Côte d'Ivoire tier-B evidence (refs #1235).** The 350 decode's evidence said 790 and 2,432 lines "in kilograms". Those counts filtered only the purchase unit. With both units in kilograms they are **653 and 2,431**; the ratios at every decile are the same either way. Corrected in `missing_codes.yml` (a comment says what changed) and in `CONTENTS.org` (dated). Recounted from the raw file. **Moves every Côte d'Ivoire hash (21 tables, 126 wave hashes) and no other**; every Côte d'Ivoire table is frame-equal to base. Must land before the release re-warm.
> - **F3 at the served level, and PR #2223's line (refs #1235).** A dated `CONTENTS.org` paragraph splits the 115 seed and 402 nitrogen households by what the decode does to their served row:
>   - seed: 99 lower and 16 lose the row (their other lines are all `Charrette`);
>   - nitrogen: 312 lower, 67 lose the row, 19 unchanged (the 350 lines are manure, compost or `Phosphate`) and 4 never had one.
>
>   It also places the input-partial lane's line (seed 100 partial / 1,003 no row, nitrogen 398 / 1,166) and reconciles it in one sentence: 100 = 99 + 1 already partial at base; 398 = 312 + 19 + 67 partial at base. Docs only.
> - **F2, Mali EHCVM `plot_labor` (refs #2009).** Two `requires_s3` tests pin, per wave and source, the rows, households, PersonDays and Wage that `Country('Mali').plot_labor()` serves for 2018-19 and 2021-22, and check each one-wave request against its slice. The review's mutant (`Mali/2021-22/_/plot_labor.py` calling the builder with `'2018-19'`) now fails 2 tests; it used to pass 258. Tests only, 0 hashes.
> - **F6, Mali EHCVM cluster GPS (refs #2083).** The hook raised `ValueError`, which `Country._market_lookup` catches. With one latitude replaced by text, `food_security(waves=['2018-19'], market='Region')` served 6,596 rows with `m` NA. The hook now raises `ClusterGpsError`, which subclasses `Exception` directly (the `IdWalkError` convention), and that call raises. Unchanged and documented: `valuation='purchase_gap_median'` falls to the `v` and national rungs with a warning, and `Feature` drops Mali. The held files carry no such value, so every Mali table is frame-equal to base. **Moves every Mali table hash (24) and the 48 wave hashes of the two EHCVM waves**, nothing else.
> - **Not changed here.**
>   - F5 (the stale Mali 2017-18 crop script pin) is drafted as a residual issue in the ledger, with its one-line test.
>   - The 2026-12-20 #2079 caveat in `Mali/_/CONTENTS.org` goes stale when PR #2225 lands; it is left for then.
>   - F8's docs nits are listed in the ledger, not taken.
>
> **Cache:** base -> head moves 45 of 559 tables, 174 of 2,345 wave hashes, 0 of 45 btf and 0 of 38 fwimp (Côte d'Ivoire and Mali only). That is one re-warm each, in the release re-warm.
>
> **Tests:** see the ledger "Tests and mutants". Measured cold in private roots on n0228.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)

## Notes after review (2026-12-21)

- **F2's gate.** The coordinator asked for a cache-gated test. The new tests are
  `requires_s3`: they skip without credentials, and on a cold root they build.
  That is the convention of the other EHCVM delivered tests
  (`test_gh1983_mali_food_live.py`, `test_ehcvm_7day.py`). A warm-only gate (as
  in `test_867_nitrogen_content.py:338`) would skip on a cold root, so the
  credentialed data-tests job would not catch the mutant. It runs in 223 s cold.
- **F2 and other lanes.** No `sweep/*` branch changes a Mali `plot_labor` input:
  - `sweep/labor-gate-20261220` touches Tanzania and Uganda `plot_labor`,
    `labor_days.py`, `derivations.py` / `.yml` and `transformations.py`, but no
    Mali script;
  - `framework-20261220` adds to Mali `CONTENTS.org` only.

  If a later lane changes Mali EHCVM `plot_labor`, the pins in `_DELIVERED`
  move with it.
- **Parallel workers.** That `ClusterGpsError` reaches the parent as
  `errors.WaveWorkerError` under parallel build workers comes from reading
  `_parallel_waves.relay`. It was not measured: every run here used
  `LSMS_BUILD_WORKERS=1`. Either way the result is an `Exception` that
  `_market_lookup` does not catch.
- **merge-tree coverage.** `refs/remotes/origin/sweep/*` and
  `refs/heads/sweep/*` hold the same tips, except `sweep/merge-queue-20261221`,
  which is local only and is in the table. Several tips moved during the
  session; the table records the ones run.

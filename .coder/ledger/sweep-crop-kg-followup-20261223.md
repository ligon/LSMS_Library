# Prior-Art Ledger — crop-kg follow-up to #2288 (issue 2210), 2026-12-23

**Next action, if resumed from here:** items 1 and 2 are committed and
verified (§7); item 3 waits on the coordinator's answer to Q-F-1 (§6).

**Search tier used:** ripgrep+git floor (GitNexus MCP unavailable,
CONNECTION_CLOSED; `rg` and `git diff` are the declared substitute).

## §1 Task, restated

The follow-up to PR #2288 (crop sale fit, ruling Q-S2-1, option 2), from the
review of #2288 (dispatch `cef16d93`, `evidence/review.md`), on branch
`sweep/crop-kg-followup-20261223` from GitHub development `29b828c5a` (#2247
merged; #2288 is `d368d64e2`, an ancestor). Scope as agreed:

1. The reviewer's three proposed tests (`evidence/scripts/proposed_tests.py`):
   each must fail when its rule is broken.
2. The `applied:` line (review finding 2): one sentence in
   `docs/guide/metrology.md` where it describes the sale `provenance` record.
3. Purchase-style record names on explicit calls only; default calls keep
   their records (and so their fit IDs) unchanged.

Constraints in the brief: Codex owns `lsms_library/metrology/` (next is
#2311) -- no edits there; leave `crop_valuation.py` alone (window 0's
`sweep/crop-valuation-checks-20261223`).

## §2 Existing machinery (this task's area)

| symbol | path | what it does | tested? | reuse / extend / new |
|--------|------|--------------|---------|----------------------|
| `_fit_sales._provenance` | `lsms_library/metrology/_fit_sales.py` (~208-292) | sale donor rule; returns training mask, validation mask, record (`applied`, `excluded_from_eligible` / `admitted_by_eligible`, `excluded_from_validation` / `validation_targets`) | `tests/test_gh2210_metrology_sales.py` | item 3 would change it (Codex's directory) |
| `_fit_food._provenance` | `lsms_library/metrology/_fit_food.py` (~165-227) | purchase rule; record names `applied_to_training`, `applied_to_validation`, counts with `_by_key` / `_by_quantity_tail` | `tests/test_gh2016_metrology_provenance.py` | the "purchase-style" names item 3 copies |
| test helpers `_trained_and_held`, `_flag`, `_evaluation`, `_fit`, `_crop`, `_row` | `tests/test_gh2210_metrology_sales.py` | synthetic sale frames, holdout masks, a row's evaluation | yes | reused by the three tests |
| reviewer's mutants `M` | `cef16d93.../evidence/scripts/muts.py` | eight single edits of `_fit_sales.py`; v3, v4, v5 survived #2288's tests | -- | reused as this task's mutant spec |

#2247 against #2288's code (read): `_fit_sales.py` is unchanged
(`git diff d368d64e2 29b828c5a`). Of what it imports, `_capeau_dercon.estimate`
was restructured (`_estimate_block` split into `_collect` / `_fit_components`,
new `hierarchy=None` argument, which the sale fit does not pass) and
`_fit_food._dimensions` gained one constant (`_DIMENSION_KEYS`, the same
four keys; a refactor). Whether the sale fits moved is measured in §7, not
inferred.

## §3 Definitions & conventions in force

- Ruling Q-S2-1 (2026-12-22, option 2): `eligible=` governs training only,
  `validate_non_donors=` governs validation; Site Q half open. Recorded in
  `.coder/ledger/sweep-crop-kg-step2-20261222.md` §6.
- Record-key choice for #2288 (keep `applied`, default fit IDs unchanged):
  accepted by the coordinator and judged "acceptable as built" by the review
  (question 2), which proposed the explicit-calls-only rename as item 3.

## §4 Invariants & assumptions

- A default sale fit's record, and so its fit ID, must not change
  (`test_the_default_record_is_the_one_before_the_split`).
- `lsms_library/metrology/` is read-only for this lane (brief, 2026-12-23).
- Docs-only and tests-only edits move no cache hash (`_build_registry` hashes
  build code, `data_scheme.yml`, country modules; not `docs/` or `tests/`).
  Measured anyway, §7.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| the three tests | reuse the reviewer's text, two docstrings added | they are the reviewer's; each kills one mutant (§7) |
| mutant spec | reuse `muts.py` (8 mutants, v6 empty) | the mutants the tests were written against |
| `applied` sentence | new, guide only | the private docstring already says it; the review asked for the guide |

## §6 Open questions for the human

- **Q-F-1 (item 3 is blocked by ownership).** The sale record is built in
  `_fit_sales._provenance`; there is no route outside
  `lsms_library/metrology/`. Sent to the coordinator 2026-12-23: (a) leave
  to commit that hunk here, or (b) a patch verified in a step clone, handed
  to Codex for #2311. Two design questions either way: does `applied` stay
  beside `applied_to_training` / `applied_to_validation` on explicit calls,
  or is it replaced; names only, or also the purchase record's `_by_key`
  breakdowns? "Explicit" would be `eligible is not None or
  validate_non_donors is True` (an explicit `False` cannot be told from the
  default without a signature change). Disclose when built: today a call
  with both arguments reproduces base's `eligible=`-only fit ID (review §1);
  the rename ends that.
- **Q-F-2.** The review's finding 3 (a guide sentence that does not parse,
  "…trains nothing and is not checked, and so is a sale whose own…"; the
  step-2 ledger's stale "No callable's body changes") is outside the stated
  scope. Not done; asked.

## §7 Measurements

All on n0092 (job 43636818) unless said; private data roots, each deleted
at step end; credentials visible except the unit tier.

- **#2247 against the sale fit, cold** (`scripts-ckg2/fits_dump.py`,
  `fits_cmp.py`; steps `ckg4-fp` at `23ac02291`, #2247's merge's first
  parent, and `ckg4-fd` at `29b828c5a`): 15 of 15 sale countries equal in
  fit ID, manifest, prices, conversions and measurements; `observations`
  232,976 in all (Tanzania 19,403 since #2270; it was 3,870). Malawi
  all-true `eligible`: 38,961 on both, record identical. So #2247's
  restructuring of `estimate` moved no sale fit. Roots 735 MB each.
- **Served frames:** the branch changes `tests/` and `docs/` only (`git diff
  --name-only 29b828c5a HEAD`), so every served frame and fit is the base's;
  the base side is the `ckg4-fd` run above.
- **Hashes**, `29b828c5a` against `d8d5c6ea2` (`ckg4-pb`, `ckg4-ph`): 0 of
  575 `_table_cache_hash`, 0 of 2,411 `Wave._input_hash` (30 `None` on both
  sides), 0 of 48 `build_transforms_fingerprint`, 0 of 38
  `framework_imports_fingerprint`.
- **Mutants** (the reviewer's `muts.py`, 8 mutants; `scripts-ckg2/
  run_mutants_all.sh`, WITHOUT `-x`, every failing test listed; step
  `ckg4-mu`, cold root 85 MB): baseline 34 passed. All 8 killed:

  | mutant | failing tests |
  |---|---|
  | v3 `validate_non_donors=True` unchecks every held-out sale | `test_validate_non_donors_leaves_ordinary_held_out_sales_checked` only |
  | v4 `eligible=` filters validation | `test_a_narrowing_eligible_does_not_reach_validation` only |
  | v5 the switch admits only the shared classes | `test_validate_non_donors_admits_this_fits_own_classes` only |
  | v1 the switch admits to vote and training | `test_both_switches_fit_and_check_as_without_the_keys` |
  | v2 the switch works only with `eligible=` | `test_validate_non_donors_admits_them_as_validation_targets_only`, `..._this_fits_own_classes` |
  | v7 the no-key branch returns one mask | 18 tests |
  | v8 `validation_targets` ignores the holdout | `test_validate_non_donors_admits_them_as_validation_targets_only` |
  | f4 held-out sales vote on the dimension | `test_a_held_out_household_casts_no_vote_on_the_dimension` |

  v3, v4 and v5 each fail exactly one test, the new one written for it; at
  #2288's head they passed every test (review, finding 1).
- **Focused tests with data** (`scripts-ckg2/pr_files.txt`: the sale and
  purchase metrology files, `test_capeau_dercon.py`,
  `test_metrology_provider.py`, `test_metrology_reader.py`, both
  `test_gh1559_*`; step `ckg4-pr`, cold root 156 MB, `-n 3`): 207 passed, 0
  skipped.
- **Unit tier as CI runs it**, credentials hidden, in three parts by file
  (`scripts-ckg2/ci_part{0,1,2}.txt`, 973 files; `ci_part.sh`, `-n 4` each,
  on n0175, job 43638242): 22,122 passed, 7,066 skipped
  (no credentials), 4 xfailed, 1 failed: part 0 6,949 passed and 1 failed,
  part 1 7,999 passed, part 2 7,174 passed. The failure is an xdist worker
  crash, not an assertion: "worker 'gw0' crashed while running
  test_feature_canonical_index.py::TestPlotTablesEndToEnd::
  test_every_corpus_shape_is_kept[plot_labor-shapes0]", after a 199 s call,
  on n0175 under load (load average 17-24) with 4 workers in 20 GB.
  Rerun alone, same head, credentials hidden, `-n 1`, 24 GB, on n0092 (step
  `ckg4-cir`): the file 82 passed, 3 skipped, that test passing in 140 s.
  It also passed in the 8-worker run at `1e1f7f3c0`. The branch touches only
  `tests/test_gh2210_metrology_sales.py` and `docs/guide/metrology.md`.
- Roots: every step's data root and clone deleted at its end (n0092:
  1.75 GB then 1.4 GB; n0175: 4.3 GB of clones and part roots).


### Carried over: checks on the `1e1f7f3c0` merge (#2288 updated to `48660b937`)

Not recorded in the step-2 ledger (a ledger commit would have put more than
the merge on the head before the merge-only check). At `1e1f7f3c0`, on n0226
(job 43588411): the PR's own test files with credentials, cold private root
(`test_gh2210_metrology_sales.py`, `test_gh2016_metrology_provenance.py`,
`test_capeau_dercon.py`, `test_metrology_provider.py`,
`test_metrology_reader.py`, `test_gh1559_price_implied_rung.py`,
`test_gh1559_survey_kg_price_screen.py`): 202 passed, 0 skipped. Unit tier as
CI runs it, credentials hidden (`creds visible: False`), `-n 8`: 21,789
passed, 6,903 skipped, 4 xfailed, 0 failed. Hashes `48660b937` against
`1e1f7f3c0`: 0 of 572 / 2,398 / 47 / 38. Conflict: one comment hunk above
`REVIEWED_OWN_SALE_KEYS`, both paragraphs kept, Tanzania's first.

---
### Phase 3 — verification

- `test_validate_non_donors_leaves_ordinary_held_out_sales_checked` — OK
  (§2, §7): the reviewer's text; kills v3 and no other mutant.
- `test_a_narrowing_eligible_does_not_reach_validation` — OK (§3 ruling
  Q-S2-1, §7): kills v4 only. Docstring added.
- `test_validate_non_donors_admits_this_fits_own_classes` — OK (§2
  `SALE_DONOR_CLASSES`, §7): kills v5 (and, with another test, v2).
  Docstring rewritten to name `SALE_DONOR_CLASSES`.
- Guide sentence on `applied` — OK (§2): matches `_fit_sales._provenance`'s
  docstring and record at this head (`applied=supplied is None`; the
  validation count present is `excluded_from_validation` or
  `validation_targets`). If item 3 lands, explicit calls' names change and
  this sentence goes with that change.
- Item 3 — not built (§6, Q-F-1).

## §8 Draft PR body (unposted)

Addresses #2210

Follow-up to #2288 from its review (findings 1 and 2), on GitHub development
`29b828c5a`. Tests and one guide sentence; no code changes, so no served
frame, fit or cache hash moves.

- **Finding 1: three tests.** Three wrong versions of #2288's
  training/validation split passed every test. The reviewer's three
  proposed tests are added to `tests/test_gh2210_metrology_sales.py`:
  `validate_non_donors=True` leaves ordinary held-out sales checked; a
  narrowing `eligible=` does not reach validation; the switch also admits
  this fit's own `SALE_DONOR_CLASSES` (Malawi's two keys, the only flagged
  sales the corpus holds). Each kills exactly one of the reviewer's three
  surviving mutants, and fails no other.
- **Finding 2: `applied`.** `docs/guide/metrology.md` now says the sale
  record's `applied` says only whether the rule governed training (false
  whenever `eligible=` is passed), and that the validation count present
  (`excluded_from_validation` or `validation_targets`) says who governed
  validation.
- **Not here:** purchase-style record names on explicit calls (the review's
  suggestion on its question 2). It needs a change to
  `_fit_sales._provenance` in `lsms_library/metrology/`, which this lane
  does not edit; it is with the coordinator (ledger §6, Q-F-1).

Checks (ledger §7): the 15 sale countries' fits are identical across #2247
(its first parent `23ac02291` against `29b828c5a`, cold). Hashes against
`29b828c5a`: 0 of 575 / 2,411 / 48 / 38. Mutants: 8 of 8 killed, each of
the three new tests killing exactly its own. Focused tests with data: 207
passed. Unit tier, credentials hidden: 22,122 passed, 7,066 skipped, 4 xfailed, and one xdist worker crash on a loaded node whose test passes when rerun alone.

Ledger: `.coder/ledger/sweep-crop-kg-followup-20261223.md`.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

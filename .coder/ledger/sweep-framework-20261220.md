# Prior-Art Ledger — sweep/framework-20261220 (framework owner, ISA backlog sweep)

For the current results see [Release measurements for v0.21.0](#release-measurements-for-v0210).

> Per-task ledger for the framework lane of the 2026-12-20 ISA backlog sweep.
> Inherits `STANDING.md` §0; cites `CLAUDE.md` (= `AGENTS.md`, a symlink) and
> `lsms_library/data_info.yml` rather than re-copying them.
> Brief: `/global/scratch/users/ligon/tmp/sue-compute/tasks/lane-framework-20261220.md`
> (lane) and `lane-country-common-20261220.md` (common rules).

**Search tier used:** ripgrep + git (floor). The `gitnexus` MCP server did not
connect this session (CONNECTION_CLOSED); per CLAUDE.md "Code intelligence", every
symbol edited below had its call sites swept with `rg` first, and the blast radius
is stated per item.

**Base:** GitHub development `04325397a` (PR #2180 merged).  Branch
`sweep/framework-20261220`, worktree `/local/job43405246/wt2/framework`.
Compute: Slurm job 43587494 (n0150), at most 12 CPUs and 60G, private data roots
under `/local/job43587494/data/fw-*`; scripts in
`/global/scratch/users/ligon/tmp/sue-compute/scripts-framework/`, durable output
in `/global/scratch/users/ligon/tmp/sue-compute/out/fw-*`.

## §1 Task, restated

Resolve the framework lane's queue (cross-country read path, diagnostics, the
data-access layer, the audit harness and tests), one commit per issue, in four
groups: (1) tests / docs / the audit harness, (2) the read path, (3) report-only
diagnostics, (4) re-warms, LAST, so the coordinator can split them into their own
PR for one release.  Groups 1-3 are expected to move 0 cache hashes; each is
probed base-against-head with a positive control.  Tracker drafts only for #1971,
#2114 and #1983.

## §2 Existing machinery (this task's area)

Per item, below (§7 onward).  The repo-wide rows of `STANDING.md` §2 apply,
in particular `get_dataframe` / `to_parquet` (the sanctioned reader and writer)
and `Wave._input_hash` / `Country._table_cache_hash` (the hash gates).

## §3 Definitions & conventions in force

- "A Failure Must Not Read as Absence" (CLAUDE.md, GH #1546): a handler that
  catches a builtin cannot tell absence from refusal.  Governs #2157.
- Derived values are first-class (CLAUDE.md "Derived Values"); a valuation that
  reuses an estimate is disclosed, not withheld, unless a ruling says so
  (#2084); ruling Q-2084 (b), 2026-12-20, withholds it from the two
  non-purchase rungs as well (`a44b3d64d`).
- Read-path edits are free only where the callable is in
  `_build_registry._EXCLUDED_CALLABLES` or reached by no fingerprint; `to_parquet`
  and `get_dataframe` are DELIBERATELY fingerprinted (CLAUDE.md, #1983/#2155:
  any edit is a corpus-wide cold re-warm).
- Canonical `household_roster.Age` is `float` (`data_info.yml`, "so DOB-derived
  fractional ages survive"); governs #2057.

## §4 Invariants & assumptions

- `countries_root()` is read-only at runtime (#803/#914/#831); governs #2024.
- `data_access` reaches no build fingerprint (#917); verified per item by probe.
- Shared framework files are edited minimally; other lanes' hunks
  (`roster_to_characteristics`, `valuation_support`, `ehcvm.py`, the
  `plot_labor` block of `data_info.yml`) are not touched.

## §5 Reuse decision

Per item, below.

## §6 Open questions for the human

- **Q-2104 (additive Price recompute).** Where a frame holds any duplicate
  key, the additive collapse (`Country._normalize_dataframe_index`, per wave;
  `Feature._collapse_duplicate_index`) re-derives Price = Expenditure /
  Quantity on EVERY row of that frame: a recorded quote becomes a unit value
  and a blank quote is filled.  Options: (a) leave it, disclosed (done: the
  note and the tests pin it); (b) recompute only on the summed groups, keep
  every other row's recorded value or blank; (c) blank Price on the summed
  groups (a sum of quotes is no quote) and keep the rest.  (b) and (c) move
  served values and, through `_normalize_dataframe_index`, every fingerprint:
  a corpus-wide cold re-warm.  Recommendation: (c) — a summed row has no
  single recorded price, and a unit value is already served by
  `food_prices(units='unitvalue')`.  Census of the frames it reaches: below
  in the #2104 section.  **Ruled (c)** (maintainer, 2026-12-20, DECISIONS.org
  G11): "blank Price on the summed groups only; every other row keeps its
  recorded value or blank".  The coordinator agreed (2026-12-20) that the
  unsummed rows of a frame holding a duplicate key moving back to their
  recorded quote or blank is the ruling's intended outcome, and that Price
  stays `reconciled` in the grain audit.  Done in group 4; measurement in
  the #2104 section.
- **Q-2057 (fractional Age).** `data_info.yml` declares `Age: float` to keep
  DOB precision, but 29 countries' `Age: int` rounded it first; the fix
  serves the fractions, which moves `household_characteristics` brackets
  (the issue measured 15,563 bracket crossings and 65 household sizes in 8
  EHCVM rounds).  Correction (as the triage recommends) or an announced
  served-value change?  The commit treats it as a correction; the
  per-country measurement is in the #2057 section.  **Confirmed a
  correction** (maintainer, 2026-12-20, G11: "ship it"), with the
  per-country CONTENTS notes added to group 4 (`5f00a1cf1`).
- **Q-2084 (prior-estimate donors in the non-purchase rungs).** #2147
  withholds them from the purchase-gap rung; `median_price` and `own_price`
  still use them, now reported (`valuation_prior_donors`).  Options: (a)
  leave them, reported (done); (b) withhold them from both rungs too, by the
  same predicate (`_purchase_gap_donors`), so a non-purchase is never priced
  from an estimate; (c) (b) as an opt-in.  (b) moves served
  `food_expenditures(valuation=...)` values in every country that registers
  such a purchase; read-path, so no hash moves.  Census: the #2084 section.
  Recommendation: (b), for one donor rule across the three rungs.
  **Ruled (b)** (maintainer, 2026-12-20, relayed by the coordinator,
  DECISIONS.org G11): "withhold the estimated donors in every rung".  Done
  in `a44b3d64d`; measurement in the #2084 section.  The Site Q half was
  then asked (coordinator, 2026-12-20: first "leave it as built and say so",
  `af1997cd9`, docs only), and **ruled the full donor rule** (maintainer,
  2026-12-20): `median_price` and `own_price` also withhold purchases whose
  quantity Site Q flags, both tails, R11's predicate and accounting.  Done
  in `7a3bf9569` (group 4; #2213 stays at `5569ab5b8`); `af1997cd9`'s text
  is replaced there.
- **Q-2084r (recipient side).**  The ruling covers donors.
  On the gap rung R11 also leaves unvalued a GAP whose own quantity Site Q
  flags (the recipient), since price x a wrong quantity is a wrong amount.
  `median_price` and `own_price` did not: a produced or gifted row whose
  quantity Site Q flags was still valued at the cell's price times that
  quantity.  Options: (a) leave it; (b) withhold such recipients too,
  counted per tail as R11 counts gaps.  **Ruled (b)** (maintainer,
  2026-12-21, relayed by the coordinator: "Blank and count, like R11"),
  for group 4; built and measured in the #2084 section.
- **Q-2012 (object columns at the writer): decided in the lane, at the
  coordinator's request ("if it fits, include it and say so").**  The
  writer now also stores an all-number object column as a number, in its
  own commit (`5e56d7b2f`, issue 2083) so it can be reverted alone.  It
  fits: the base census found no identifier and no index level that is
  all-number (the key-like columns are `mixed` and stay text), and every
  served value is equal as a number with every null kept.  For the
  maintainer: #2031's triage prefers per-column typing to anything at the
  writer.  The cast is not a rebinding (the cold frame is still not the
  written one, so Senegal's flags read `object` cold and `boolean` warm);
  it makes the cached read equal the uncached one, which is #2083's scope
  rule.  #2031's broader question stays open.  **Ruled** (maintainer,
  2026-12-20): keep the writer cast in group 4; #2031's per-column typing
  question stays open.

---

## Item log

(One section per issue, in commit order.)

### #2162 — purchase-gap rung after #2154 (Group 1, tests + docs)

- **Reconcile.** Open; nothing on development since `af21638a8` touched these
  lines (re-anchored: the registry entry `lsms_library/derivations.yml:132-146`,
  `AGENTS.md:738`, the `_valuation_geo` call `country.py:11477`, the D comment
  `transformations.py:4382`).
- **Idiosyncrasy.** EHCVM `vague` is a sample split, each grappe in one vague
  (`Burkina_Faso/_/CONTENTS.org:206-233`); Burkina Faso 2021-22 holds two catalog
  entries (panel + cross-section, GH #1276 `subdir=`), each with `vague` 1 and 2,
  which is why it is the sixth two-pass round the registry text left out.
- **Done.** A: registry text, AGENTS.md and the 2147 ledger say six rounds,
  71,727 of 112,261 (63.9%), Burkina 2021-22 16,433 of 22,555 (72.9%) (the
  issue's figures; not re-measured here, they are the #2154 review's). D: the
  comment now says what `median_price` does NOT report (the qualifier-only
  District loss).  E, F: ledger corrected in place, each marked
  `[corrected 2026-12-20, issue 2162]`.  B: `TestCountryPathLadderWording`, a
  stub Country with the REAL `_valuation_geo` and a Region-only
  `cluster_features`, reads the gap wording.  C: two clusters with a null Region.
  G: every `withheld` key, both values served, never donates.
- **Not done (option, not required).** D's alternative, a gap-ladder warning for
  the qualifier-only District loss in a combined call, is not built: the comment
  correction satisfies D.

### #2150 — food_audit 7B screens: untested rules and the column-mapping replay (Group 1)

- **Reconcile.** Open.  #2155 added `missing_codes=False` to the two reads of
  `section_7b_unit_labels` / `last_purchase_screen` (`food_audit.py:766, 800` at
  base); nothing else moved.  Re-anchored: `eligible` `food_audit.py:688`,
  `reference` `:703`, the docstring nit `:604`, the PEP 8 nit `:819-821`.
- **Idiosyncrasy.** EHCVM section 7B carries a 7-day consumption grid and ONE
  last purchase up to 30 days old (`s07bq06` recency codes 1-3 = yesterday / 7 /
  30 days; `Burkina_Faso/_/CONTENTS.org:528`, GH #876); the screens' `recent`
  terms exist because an older purchase is not evidence about the same week.
  Burkina 2021-22 is the one wave with two section 7B files (panel and
  cross-section), which is why 16 waves hold 17 files.
- **Done.** N1: three rows in `_frame()` (a non-recent kg peer, a sized kg peer, a
  non-recent reference) and `test_peers_and_references_are_recent_and_peers_size_free`;
  the summary pin `high_unit_value judged` moves 23 -> 24 because row 43 is paid
  and in a supported cell (it is judged, but is no reference).  N2 (tests only,
  as the brief allows): `test_section_7b_unit_bindings_are_the_plain_columns`,
  over all 16 section-7B waves, pins each unit myvar to its own column by a plain
  string and refuses a per-file override of it, so the formatter-only replay
  cannot drift from the build unnoticed.  Nits: the `:604` docstring (code 101
  has no value label in Burkina 2018-19 or Togo 2018), PEP 8 at `food_audit.py`
  `:820` and the test file's `:276` and `:474`, the Burkina CONTENTS 49.99999412.
- **Not done.** The wrong merge-commit message of `c09c5ea38` ("No file overlaps
  this branch") is a published message; it is not rewritten (recorded here).
  Reading the bindings from `Wave.column_mapping` instead of pinning them would
  edit `food_audit.py`'s logic; the pin is the tests-only half the brief allows.

### #1966 — subprocess key comparisons start from fresh fingerprint memos (Group 1, item 1 only)

- **Reconcile.** Open, three items.  Brief scope: item 1.  `f3b65f150` (#1980) had
  put the fixture on `test_gh1288_uganda_livestock_source_module.py`; four files
  carried it at base.
- **Finding that narrows the issue.** A static census (`ast`, every `tests/*.py`)
  of test functions and fixtures that BOTH launch a real child (or re-install
  `REAL_RUN` into the library) AND compute a cache key in the parent finds 20, of
  which 4 had the fixture.  The issue's Mali 2018, Malawi 2016 and Uganda 2015
  named-source tests are NOT among them: they compute every key in their child
  (`def child(...)`, run as `python -B __file__ ...`), so no parent memo enters
  the comparison and the fixture cannot help them.  Their recorded failures were
  subprocess timeouts (75 s), the #2092 family, not a key mismatch.  The
  Tanzania `plot_features` module test (`:127`, the issue's lead case) IS a
  parent-vs-child comparison.
- **Idiosyncrasy.** Tanzania's script-path tables (named-source `plot_features`,
  `shocks`, the 2008-15 multi-round folder) are built by `make` children; that is
  why most of the flagged tests are Tanzania fixtures (`Tanzania/_/CONTENTS.org`,
  `materialize: make`).
- **Done.** `fresh_process_fingerprints` on the 16 missing functions (9 in
  `native_original_contract` through its autouse fixture, placed after `model`
  so it clears the memos `model`'s IO stubs could leave; the rest first in the
  signature, so it is set up before any key-computing fixture).
  `test_uganda_crop_condition.py`'s MODULE-scoped build fixture calls
  `_build_registry.clear_caches()` itself (hypothesis, not reproduced: the
  function-scoped fixture cannot serve a module fixture).  New
  `tests/test_gh1966_subprocess_key_fixture.py`: the detector, a known-set check
  (so it cannot pass vacuously), the rule, and four synthetic modules.
- **Not done (split).** Item 2 (the one-off make-child abort, watch only) and
  item 3 (the child's stderr tail on `CalledProcessError`): see the residual draft
  in the PR body.  The optional self-diagnosis (recompute after `clear_caches` on
  a mismatch) is not built.

### #1970 — audit harness: route the batch-4 and #1983 warnings by type, drain the attrs (Group 1)

- **Reconcile.** Open.  At base `scan.py:253-258` has no `ReportedKgFactorPriceWarning`
  row; no `FoodExpenditureCoverageWarning`, `SuspectCodeWarning`,
  `food_expenditure_coverage`, `units_unavailable`, `labels_ambiguous` or
  `missing_codes` anywhere in `scan.py`.  `labels_unavailable` IS drained
  (`scan.py:1685, 1841`, #1986), so item 3 narrows as the triage says.
- **Idiosyncrasy.** The #828 coverage warning is one aggregated message per call
  naming `"<Country> <wave> <role>: n"`, a form `_country_pattern` does not
  attribute, so a Feature-level warning lands `country: null`; the per-country
  record is the attrs drain.  The #828 reviewed scope is keyed by served `t`
  (`_food_expenditure_coverage._REVIEWED_SOURCES`: EHCVM x6, Ethiopia, Malawi,
  Mali 2014-15, Nigeria, Tanzania).
- **Done.** Typed routes: `reported_kg_factor_price` (ahead of its parent),
  `suspect_code` (ledger family; table from the message prefix), and a new
  disclosure family `food_expenditure_coverage` / `labels_ambiguous`
  (`expected: true`) / `value_label`.  Drains, counts only: Phase 1a
  `missing_codes_report` (`warn` only where tier-C cells were counted); Phase 2
  `food_expenditure_coverage_report`, `labels_ambiguous_report` (no example
  dict), `units_unavailable` (consumes Feature's one matching aggregated warning,
  as `labels_unavailable` does).  README route list and fingerprint-migration
  row.  `tests/test_gh1970_feature_audit_routing.py`.
- **Not done.** `LabelPassThroughWarning` / `labels_unmatched` still land as
  `runtime_warning`; not asked by the issue, a one-row follow-up.  The
  `food_purchase_coverage` attrs (#2147) are not drained.

### #2039 — audit harness: a blanked cell grades the same cold and replayed (Group 1)

- **Reconcile.** Open.  Base `scan.py:287-294` classifies by warning class;
  `_REPORT_CHECKS['grain']` grades every grain report B (`scan.py:582-586`).  The
  library classes are pinned (`tests/test_gh868_reduce_to_agreed_ledger.py:99,
  403-405, 434-435`), so the fix is harness-side, as the triage says; a library
  replay class would move every hash (`_replay_grain_audit` is fingerprinted).
- **Idiosyncrasy.** Uganda's `cluster_features` hook hands the household frame to
  `reduce_to_agreed(on_conflict='na')` (`uganda.py:370`; `Uganda/_/CONTENTS.org`
  GH #868 entry): the `market='Region'` path of the issue.  Mali uses the same
  reducer (`mali.py:852, 860`; `Mali/2017-18/_/crop_production.py:211`).
- **Done.** `_typed_warning_finding` reroutes a `GrainCollapseWarning` that opens
  with `_format_grain_report`'s fixed `cells_blanked` phrase to `grain_conflict`;
  both paths carry `metrics {"table", "kind": "cells_blanked"}`.
  `_attribute_blanked` gives a cold finding the (country, table) of the
  `cells_blanked` report filed during the same build (ids snapshotted before the
  build), else that country's reports already in the ledger; only when they name
  one pair.  The ledger drain grades `cells_blanked` as `grain_conflict_report` C.
  Destructive collapses unchanged (B).  `tests/test_gh2039_audit_blanked_cell_grade.py`
  (the issue's synthetic frame, both paths, drain, row loss, ambiguity, phase 1a).

### #2145 — the CI wrapper publishes a failing test's line and exception class (Group 1)

- **Reconcile.** Open.  The one failure (run 49933482360 attempt 1) passed on
  rerun; the issue's option 2 is the actionable half.  Brief: no credentialed
  replay (option 1 is not attempted; it needs credentials and the exact xdist
  file order).
- **Idiosyncrasy.** The data suite runs `pytest -n 2 --dist=loadfile --tb=short
  --assert=plain` (`pr-data-validation.yml:322-325`), so a failure's JUnit text
  is the SHORT trace: `path:N: in func` lines and an `E   Name: message` block;
  the long-style `path:N: Name` crash line never appears there.  Both forms are
  parsed; the message head is the last resort.
- **Done.** `_junit_failure_report` (the old `_junit_failure_locations` keeps its
  contract and now wraps it): per mapped failing case, the deepest line of the
  checked-in test file in the trace (published only if within the committed
  blob's length) and the exception class (published only if builtin, pytest's
  `Failed`, a standard-library `module.Name` imported by the wrapper, or a class
  the revision's `*.py` define, via `git grep` at the fixed revision, at most 8
  lookups).  New line `junit <outcome> <file>::<function> line=N exception=Name
  count=k`, printed only when one of the two validated; it rides into the GitHub
  notice.  `tests/test_gh2145_ci_failure_line_and_type.py` (8 parse cases, an
  error in a method, the message head, the unchanged locations contract, and a
  real pytest child through the wrapper).
- **Not done.** The order-dependence reproduction (issue option 1): needs
  credentials; with this line published, the next recurrence names the failing
  assertion's line, which settles which of the issue's two candidate assertions
  failed.

### #2104 — `food_acquired.Price` is an optional survey field, not API-derived (Group 1)

- **Reconcile.** Open; #2155 (merged) touched other `data_info.yml` tables only.
  No general Price fill exists: `_finalize_result` (country.py:5702-6187)
  writes no `Price` (pinned by AST).  Readers of `api_derived`:
  `diagnostics._load_api_derived` / `_check_declared_columns` and
  `tests/test_table_structure.py::test_declared_columns_present`.  No reader of
  a canonical `optional` exists for this column.
- **Idiosyncrasy (per declaring country).** Five schemes declare
  `food_acquired.Price` (`Price: float`, required in their own scheme):
  GhanaLSS, Guatemala, Nepal, Panama, Uganda.  Uganda's quote is a separate
  question (`h15`-type market/farmgate price, `Uganda/_/data_scheme.yml:97-105`);
  GhanaLSS 1991-92 / 1998-99 / 2012-13 purchases carry `Price = NaN` by
  construction (`{wave}/_/food_acquired.py`), so its column is real but sparse;
  Nepal has no microdata.  Malawi declares no Price and serves none.
- **Done.** The entry is `optional: true` (was `api_derived: true`); the note
  says what Price is, that nothing fills it, what absent and blank mean in the
  `*price` modes, that the `*value` modes never read it, and the one read-time
  recomputation (additive collapse).  Diagnostics' absent-column skip no longer
  covers Price, so a country that DECLARES Price must serve it, as its own
  scheme says.  **Measured on the base build (fw-base-f):** the four declaring
  countries with data all serve the column (Uganda 356,836 rows, GhanaLSS
  5,328,568, Guatemala 215,982, Panama 570,942: `cols` include `Price`), so no
  served frame's `declared_columns_present` grade changes; Malawi
  1,303,269 rows, no `Price` column (undeclared, so ungraded).
- **Residual (not done), corrected by the node run of the first commit.** The
  additive recompute (country.py:15032-15033, feature.py:929-930) re-derives
  Price = Expenditure / Quantity on EVERY row of a frame that holds a
  duplicate key, not only on the summed rows: the first test as written
  (summed row only) failed on the node, `assert 5.0 == 7.0` for the
  non-duplicated row h2, both routes.  So in such a frame a recorded quote is
  replaced by a unit value and a blank quote is filled with one.  The note and
  the tests now state and pin that (second #2104 commit); the census below
  sizes it.  Changing it moves served values and, through
  `_normalize_dataframe_index` (in every fingerprint), forces a corpus-wide
  cold re-warm: §6 Q-2104.
- **Environment, not the change:** `tests/test_table_structure.py::
  TestCachePopulation::test_at_least_one_country_has_cached_data` fails in an
  empty private data root by design ("No cached parquets found ... 456
  declared pairs skipped"); it would fail identically at base.
- Tests: `tests/test_gh2104_food_acquired_price_schema.py`.
- **Ruling Q-2104 (c), `3fb99fdb8` (group 4).**  Both additive collapses
  serve a summed row's `Price` blank and every other row its own recorded
  `Price` or blank (`summed = grouped.size() > 1`, `Price.mask(summed)`, at
  `Country._normalize_dataframe_index` and `feature._collapse_duplicate_index`).
  `Price` stays `reconciled` and out of the completeness score, so no
  `GrainCollapseWarning` fires and `LSMS_GRAIN_STRICT` does not trip.
  - **Measured cold** (`fw-q2104-base-de7cdc5` / `fw-q2104-cand-de7cdc5`,
    each its own root, `census2104c.py` wrapping both collapse sites and
    saving every served frame; `compare2104c.py`), the five countries that
    serve `food_acquired.Price`.  Three classes, as agreed with the
    coordinator:
    1. *Frames with no duplicate key: unchanged.*  At the Country route no
       collapse runs in any of the five (no capture fired), and
       `food_acquired` is frame-equal in all five; `food_prices` is
       frame-equal in all four `units` modes in all five.  At the Feature
       route Guatemala, Panama, Serbia and Uganda are frame-equal.
    2. *Summed rows: unit value -> blank.*  Only GhanaLSS's Feature frame
       has one (assembly drops `visit`, GH #1008): 4,703,773 rows sum into
       1,081,487 (930,882 purchased, 150,605 produced); 1,052,683 unit
       values become blank, 28,804 were blank already.  150,558 of these
       rows had a recorded quote among their inputs and for 130,973 every
       input quoted the same price; the ruling blanks those too (pinned:
       `test_a_summed_row_is_blank_even_where_its_quotes_agree`).
    3. *Rows standing alone in a frame with a duplicate key: unit value ->
       their recorded value or blank.*  GhanaLSS Feature, 624,795 rows:
       584,702 unit value -> recorded blank, 40 unit value -> a different
       recorded quote, 888 blank -> recorded quote; all 624,795 now equal
       their own input row (the invariant, checked against the
       pre-collapse input at the capture).
    GhanaLSS Feature totals: 1,706,282 rows, index and every other column
    equal; `Price` differs on 1,638,313, non-null 1,676,514 -> 40,017.  Of
    the 1,637,385 values blanked, 1,107,464 are the fabricated 1.0 on
    `u='Value'` rows (Trap 9's Victim 2): 1,063,355 purchased, 44,109
    produced.  1991-92's recorded farmgate prices are blank in Feature both
    before and after (its 28,809 produced rows have no `Expenditure`).
  - Cache: `_normalize_dataframe_index` is in every fingerprint, so every
    hash moves; it rides group 4's re-warm.  Not separately probed.
  - **Scope, checked statically.**  The mask needs `Price`, `Expenditure`
    and `Quantity` in one frame on the additive branch, which runs only for
    a table in `_ADDITIVE_MEASURE_COLUMNS` (`food_acquired`, `assets`).
    `assets` carries `Value` alone.  Of the country `data_scheme.yml` files,
    only GhanaLSS, Guatemala, Panama and Uganda declare `Price` beside both
    on `food_acquired`; Serbia serves one undeclared.  Those are the census's
    five, so it covers every frame the change can reach.
  - Tests: the candidate's first run (28 files, cold root) failed 20 pins
    in `test_gh1499_numeric_additive.py` (four tests asserting 22 / 5 and
    -22); those, and `test_mali_1594_raw_food_sentinel.py` (16,325 / 3),
    now assert the blank.  Re-run (`fw-q2104t-5f00a1c`): 925 passed, 0
    failed.  Mutants M2104a-g killed (no blanking, blanking a one-row group
    and the old whole-frame re-derivation, each at both sites; `Price`
    voting on the selection).
  - Docs: `data_info.yml` note, `most_complete_row` docstring and comments,
    AGENTS.md (additive bullet; the #871 exclusion), GhanaLSS CONTENTS.org
    (Trap 9 heading and a dated entry) and the GhanaLSS scripts' comments.
    Left: Malawi `categorical_mapping.org:261` ("re-derive Price over the
    frame"); Malawi serves no Price and the file is a Malawi build input in
    another lane's country.

### #2092 — Uganda Make tests: profile, and child deadlines with headroom (Group 1, tests only)

- **Reconcile.** Narrowed 2026-12-19 after PR #2170 (income child 150 -> 420 s).
  Remaining: profile/reduce setup; the two sibling plot-leaf tests (75 s, 125 s).
- **Idiosyncrasy.** Uganda's `income` is a `materialize: make` country builder
  that consumes two library-managed siblings (`earnings`, `enterprise_income`,
  `Uganda/_/Makefile`), built in a fresh private Make root each time
  (`fresh_make_country`), each sibling's builder in turn running one
  `prepare_make_waves` subprocess per wave.  The plot-leaf tests drive the
  seven stock Uganda plot_features wave recipes (`{wave}/_/plot_features.py`).
- **Profile** (step `fw-2092prof-1e732b6`, n0226, 2 CPUs, a cProfile
  `sitecustomize` in every Python process, deadlines lifted in the clone
  only).  Unprofiled serial durations: income `[absent]` 94.7 s, `[partial]`
  78.1 s, seven-plot 75.2 s, 2015 plot_features 46.7 s, real-income 18.4 s.
  Income `[absent]`: 20 Python processes; the child's 160 s (profiled) is
  147 s waiting on subprocesses, two passes (cold; after sibling drift) of
  `earnings` and `enterprise_income` builders (~31 s each, of which 13.4 s
  `prepare_make_waves` = two per-wave children at ~6 s) plus `income.py`.
  Seven-plot: 19 processes, slowest child `B-stale` 64 s (seven wave scripts
  at 5-8 s).  2015: 7 processes, slowest child `cold A` 35 s.  A wave
  process is ~4.8 s profiled, of which `import lsms_library` is 3.25 s and
  **2.05 s of that is `cfe`** (`transformations.py:13 from cfe.df_utils import
  use_indices`, which pulls in consumerdemands, ligonlibrary incl. its Google
  API client, matplotlib.pyplot and scipy.stats), plus 0.7 s loading
  Uganda's `missing_codes_tier_a.yml`.  The tests' own setup (synthetic CSVs,
  sidecars) is milliseconds: **no avoidable test setup**; the cost is the
  library's process fan-out times its import cost.
- **Done (tests only).** The two sibling children get the income test's 420 s
  (`CHILD_DEADLINE`), with the measured basis in a comment; every assertion
  untouched.  `tests/test_gh2092_child_deadlines.py` pins every child in the
  three files to a finite deadline in [300, 600) s.
- **Not done (residual, framework).** Making `cfe` lazy would cut ~2 s from
  every wave/country subprocess corpus-wide, but `use_indices` is also imported
  at module level by `Uganda/_/uganda.py`, `Ethiopia/_/ethiopia.py` and
  `Uganda/_/regions_are_markets.py`, so the Uganda tests gain nothing unless
  those country modules change too (each a full country re-warm).  Draft
  residual issue below.

### #2157 — `_valuation_geo` degrades only for an absence (Group 2)

- **Reconcile.** Open; the handler (`except Exception`) is unchanged at base.
  PR #2154's review measured the hazard with a simulated `NullReadError`
  (Niger national fills 6,626 -> 32,768; Burkina 5,103 -> 27,759).
- **Idiosyncrasy.** GhanaSPS and Panama declare no `cluster_features` at all
  (`Country.__getattr__` raises `AttributeError`), so for them the ladder is
  `v` -> national by design; Benin and Togo build `cluster_features` through
  `reduce_to_agreed(on_conflict='raise')`, so a conflict there is a
  `GrainConflict`, a refusal, which the old handler turned into a coarser
  price; Nepal declares `cluster_features` but holds no microdata.
- **Done.** The handler catches `FileNotFoundError` (a source not held) and
  an `AttributeError` from a country that does not declare the table; any
  other exception, and an `AttributeError` from a declaring country,
  propagates.  Tests updated where they pinned the old contract
  (`test_own_production_valuation.py`: the stubs raised `RuntimeError` and
  expected a degrade; now `FileNotFoundError` degrades, `RuntimeError` /
  `KeyError` / `ValueError` raise; an undeclared table degrades and a declared
  one's `AttributeError` raises.  `test_gh1906_feature_audit_harness.py`: a
  `GrainConflict` now reaches `scan._build` as an error, still withheld).
  `scan.py` comment updated.
- **Census at base** (step `fw-census2157-base`, n0150, base code on the
  warm base root `fw-base-f`; `_valuation_geo(waves, rungs=
  'purchase_gap_median')` for every food country, all waves and each wave):
  the handler fires only for GhanaSPS and Panama (`AttributeError`,
  undeclared; unchanged by this commit) and Nepal all-waves
  (`RuntimeError: Could not materialize Nepal/cluster_features`, no
  microdata; now raises, and Nepal's `food_acquired` has no microdata either).
  EthiopiaRHS 1989, Nepal per wave and Peru 1985/1990/1991 return an empty
  frame (no rungs), not an exception: unchanged.  No served valuation moves.

### #2038 — valuation keys keep exact identities; blank places do not pool (Group 2)

- **Reconcile.** Open.  The 12-18 triage scoped it to `_geo_key_tokens`
  ("treat blank strings as missing; no float round trip for integer codes").
  Located the float round trip: `transformations._level_or_column` is defined
  TWICE (lines ~3608 and ~5550); the later one, which wins at module level,
  returns `Index.to_numpy()`, and a nullable `Int64` level holding a missing
  value comes back float64 (verified, pandas 3.0.6: `[2**53, 2**53+1, 2**53,
  NA]` -> `9.00719925e+15` twice; `astype(str)` spells it `'...992.0'`).
- **Idiosyncrasy.** No country module is touched.  The served `v` / `u` / `j`
  levels are strings in every food country measured at base, so the integer
  half guards caller-supplied frames; the blank half bears on any served
  geography label that is `''` (census below).  Tanzania 2014-15's genuine
  null clusters (59 households, two candidate origin clusters, CONTENTS.org
  under #323) are the issue's motivating case and keep their null handling.
- **Done.** New `_key_values(df, name)` (exact Python objects for an
  extension dtype, otherwise as before) replaces `_level_or_column` at the
  valuation key sites only (`s`, `t`, `j`, `u`, `i` in `food_acquired_valued`
  / `_own_price_rung` / `_household_codes`, `v` in `_median_price_rung` and
  `_purchase_gap_ladder`, `j` in the purchase-gap cell); `_level_or_column`
  itself is untouched (it sits in the kg-factor closure that
  `framework_imports_fingerprint` folds for Ethiopia, GhanaLSS and Uganda).
  New `_identified()` treats `''` / all-blank text as unidentified in
  `_geo_key_tokens`, `_qualified_geo_tokens` (either half) and the two
  "resolved to nothing" counts.  The strict xfail
  `test_a_blank_geography_does_not_pool` now passes as a plain test; new
  `tests/test_gh2038_valuation_key_identity.py` reproduces the issue's table
  (Int64 u and v: 210 -> 120 and 300; `''` v: 210 -> 300).
- **Follow-up commit (node run of the first).** 4 failures in
  `tests/test_food_valuation_support.py::test_geography_checks_exact_cluster_before_join`:
  the #1998 support diagnostic REFUSED an Int64 cluster key because the
  ladder used to round it; the ladder is now exact, so the refusal no longer
  fires.  Finished the job rather than keep a refusal for a fixed defect:
  the geo join now reindexes an object copy of the map (an unmatched cluster
  used to put a null in a numeric `Area` and pass it through float64, the
  issue's "partial geography join" clause), and `food_audit.
  _validate_ladder_keys` reads `tr._key_values`, what the ladder now reads.
  Three support tests that pinned refusals now pin agreement with the text
  spelling; a refusal remains where two values share one spelling (`1` and
  `'1'`).
- **Not done.** The issue's "integer and string spellings of a wave collide"
  and "inconsistent period or currency metadata" clauses: `t` is served as
  text corpus-wide, and the currency check is #1998's diagnostic; no code
  change here.

### #2057 — a country's `Age: int` no longer rounds the canonical float Age (Group 2)

- **Reconcile.** Open; base `_enforce_declared_dtypes` rounds every `int`
  column, then `_enforce_canonical_dtypes` casts `Age` to `Float64`.
- **Audit (pure YAML, every `data_scheme.yml` against `data_info.yml`
  Columns).** The only (table, column) where a country declares `int` or
  `float` against a different canonical numeric type is `household_roster`
  `Age`: 29 countries declare `int` (Armenia, Azerbaijan, Benin,
  Burkina_Faso, Cambodia, China, CotedIvoire, Ethiopia, EthiopiaRHS,
  GhanaLSS, Guinea-Bissau, India, Iraq, Kazakhstan, Kosovo, Liberia, Malawi,
  Mali, Nepal, Niger, Nigeria, Senegal, Serbia and Montenegro, Serbia, South
  Africa, Tanzania, Timor-Leste, Togo, Uganda).
- **Idiosyncrasy.** The EHCVM rosters (Burkina Faso, Guinea-Bissau, Mali,
  Niger, Senegal, Benin, Togo, CotedIvoire 2018-19) compute age from birth
  components and the interview date, so their parquets hold fractions;
  Uganda 2009-10 to 2011-12 hold whole years at the wave stage (the issue
  measured no change there).
- **Done.** In `_enforce_declared_dtypes`, a declared `int` on a column the
  canonical schema declares `float` FOR THAT TABLE is cast to `Float64`
  without rounding; any other `int` still rounds (an `Age` in another table,
  `Generation`).  Stale docs corrected: CLAUDE.md (AGENTS.md) "Gotchas" bullet,
  the `_finalize_result` comment and the `_enforce_canonical_dtypes`
  docstring (both said canonical Age was int).  Cache: the function's callers
  `_finalize_result` and `_empty_declared_frame` are in
  `_EXCLUDED_CALLABLES` (triage); hash probe below.
- **No build reads the served roster.** `rg '\.(household_roster|
  household_characteristics)\(' lsms_library/countries lsms_library/*.py`:
  only comments, docstrings, `demands.py`, `diagnostics.py` and
  `visualizations.py`, none of them a build; so no parquet bakes the served
  Age, and the 0-hash result is the whole cache cost.  No test pins a
  household-characteristics count.
- **Measured, cold, base against head** (base `fw-base-roster-root` on n0150,
  head `fw-2057-14350ae` on n0226, both cold private roots; `household_roster`
  and `household_characteristics` for the 29 declaring countries; Armenia
  and Nepal hold no microdata, so 27 compared, 2,864,193 people).  In every
  country the index, the null pattern and the dtype (`Float64`) are
  identical, and every changed Age rounds back to the base value: the
  rounding is the only change.  17 countries change nothing (Azerbaijan,
  Cambodia, China, GhanaLSS, India, Iraq, Kazakhstan, Kosovo, Liberia,
  Malawi, Nigeria, Serbia and Montenegro, Serbia, South Africa, Tanzania,
  Timor-Leste, Uganda: whole years at the wave stage).  Ten change:

  | country | people | Age changed | cross a bracket | cross 4 | newly under 1 | households: counts changed | size changed | added |
  |---|---:|---:|---:|---:|---:|---:|---:|---:|
  | Benin | 85,003 | 81,937 | 4,799 | 1,271 | 1,046 | 3,852 | 24 | 2 |
  | Burkina_Faso | 197,768 | 79,379 | 4,931 | 1,330 | 1,370 | 3,893 | 28 | 0 |
  | CotedIvoire | 176,279 | 105,969 | 6,061 | 1,845 | 1,758 | 4,992 | 60 | 0 |
  | Ethiopia (2013-14 only) | 126,376 | 570 | 42 | 12 | 5 | 39 | 0 | 0 |
  | EthiopiaRHS (1989-1999) | 51,574 | 15,304 | 1,162 | 315 | 496 | 861 | 0 | 0 |
  | Guinea-Bissau | 84,340 | 68,304 | 4,159 | 1,068 | 881 | 3,234 | 12 | 1 |
  | Mali | 220,732 | 55,781 | 3,437 | 969 | 1,083 | 2,128 | 6 | 0 |
  | Niger (2018-19 only) | 121,956 | 10,085 | 712 | 245 | 293 | 592 | 2 | 0 |
  | Senegal | 129,650 | 97,285 | 5,811 | 1,313 | 1,353 | 4,085 | 48 | 1 |
  | Togo | 56,295 | 51,549 | 3,148 | 796 | 752 | 2,634 | 17 | 0 |
  | **total** | 2,864,193 | **566,163** | **34,262** | 9,164 | 9,037 | **26,310** | **197** | **4** |

  2026-12-21, PR #2213 round 3: development now carries PR #2222 (GH #2204,
  the Ethiopian leap year and the `Miaziya` / `Nehassie` spellings), which
  dates more ESS2 births.  The Ethiopia row is re-measured against it, cold:
  development `5b50bfdea` (rounded) against PR #2213 merged with it
  (`60c25cebb`).  Ethiopia's Age changed goes 533 -> 570, bracket crossings
  41 -> 42 and households with changed counts 38 -> 39; the other Ethiopia
  columns, and every other row, are as first measured (the other countries
  were not re-run: #2222 changes only `calendars.py`, which only Ethiopia
  2013-14's roster hook reads day by day).  The totals move by the same
  amounts.  Against the same merged tree with `calendars.py` as it was
  before #2222, #2222 itself moves 70 served Ethiopia ages (33 by -0.01
  years, 37 newly dated) and 3 households (`03020501907018`,
  `12030100107200` and `07120102802002`); rounded it moved 14 and 2.

  "Households added" are households whose only counted member is a
  zero-month infant (age < 1 now, 1 rounded), admitted by the `age < 1`
  residence rule; no household is removed.  The issue's eight EHCVM rounds
  reproduce exactly (e.g. Burkina 2018-19 33,353 and 2021-22 46,026 rounded,
  4,931 bracket crossings; Guinea-Bissau 2018-19's one added household);
  Benin, CotedIvoire, Togo, Senegal 2021-22, Ethiopia 2013-14 and EthiopiaRHS
  are beyond its census.
- **CONTENTS.org.** The ten moving countries belong to other lanes; no
  country file is edited for this item (common rules: own files plus queued
  framework files).  The served change is recorded here and in the PR body.
  (Later items did add dated entries to Mali, Senegal and Burkina Faso:
  each records a change specific to one country's data, in a hunk away
  from the other lanes'.  #2057's change is the same rule in ten countries,
  so a line in each is left as an open follow-up, not done here.)
  **Done in group 4, by ruling (`5f00a1cf1`, Q-2057 confirmed):** a dated
  entry in each of the ten, giving that country's numbers from the table
  above, per wave from `fw-2057-14350ae/compare2057.json`, and the reason
  its parquets hold fractions (EHCVM: `age_handler`'s birth-date age from
  `s01q04a`, `s01q03a`-`c`; Ethiopia ESS2: the Ethiopian-calendar birth
  date against 1 July 2013; EthiopiaRHS: not traced, said so).  Niger
  2021-22 declares the same fields as 2018-19 yet holds whole years; not
  traced, said so in its entry.  Placed after each country's roster or
  Presence section (end of file for Ethiopia and EthiopiaRHS; Ethiopia's
  moved on 2026-12-21 to before its #2141 entry, because `ethiopia-kg`
  appends at the end of that file and the two conflicted); merge-tree
  clean against all twelve other lane tips then on origin (the conflict
  with `framework-g123` is `af1997cd9`'s, in `transformations.py` and
  `food_audit.py`; see "Merge-tree at the end").
- Tests: `tests/test_gh2057_fractional_age.py` (the 29-country census, the
  issue's values, brackets, the table key, every declaring country's real
  scheme entry, the zero-month infant and one-year-old), 601 passed with the
  dtype-adjacent suites; M2057a (branch disabled) and M2057b (any-table
  canonical lookup) killed.  Hash: 0 moved (step `fw-2057-14350ae`).
- **Served-value change** (§6 Q-2057: the triage asks the maintainer to
  confirm this is a correction, not an announced change, before release).

### #2024 — offline `get_data_file` serves a tracked file's L1 blob (Group 2)

- **Reconcile.** Open; nothing at base touches it.  `get_data_file`'s step 1
  checks the cache copy and the config tree, then calls `permissions()`; the
  L1 blob is read only inside the `dvc_readable` branch, after
  `_ensure_dvc_pulled` (a remote GET when the blob is absent).  Offline, with
  no readable remote, a held blob is reported as "No permissions available".
- **Idiosyncrasy.** Two L1 layouts coexist (DVC 2 flat
  `dvc-cache/ab/cdef...`, DVC 3 `dvc-cache/files/md5/ab/cdef...`), the blob is
  named by its md5 with no suffix, and `get_dataframe` already reads either
  layout straight from the sidecar (`local_tools._dvc_cache_path`) with no
  permission check: the two readers disagreed about the same file (the
  issue's `Ethiopia/2011-12/Data/sect5a_hh_w1.dta`).
- **Done.** Step 1b, ordinary reads only (`populate_cache`, `_source_url`
  and `_subdir` keep their acquisition route): `_copy_local_l1_blob` locates
  the blob with `_dvc_cache_path` (sidecar parse plus two `stat`s: no
  network, no lock), serves it only if its lexical path is one of the two
  layouts under the L1 directory with 2 + 30 lower-case hex digits (a
  sidecar md5 such as `'..' + /abs/path` otherwise resolves outside the cache:
  test `test_a_sidecar_cannot_point_outside_the_cache`), and copies it to the
  usual `data_root()` destination under its own name, through a
  `.part` file renamed into place.  The blob is trusted by its content
  address, as `get_dataframe` trusts it; it is not re-hashed (a re-hash would
  cost a full read of each file).  A miss falls through to the unchanged
  permission gate.  `_require_md5=True` was not used because the existing test doubles
  of `_dvc_cache_path` (four in `test_gh763`, one each in `test_gh1276` and
  `test_gh2110`) take positional arguments only; the
  containment check covers the same hazard and also rejects their
  non-cache fakes, so those tests keep exercising the remote route.
- **Hash.** 0 of 559 / 2,345 / 45 / 38 (`fw-2024-9146ce9`), as #917 measured
  for `data_access`.
- Tests: `tests/test_gh2024_offline_l1_blob.py` (both layouts with the
  permission gate, the S3 fetch, DVC and sockets all failing the test if
  reached; the extension survives; no partial file; a missing blob, five bad
  sidecars, a blob in another root, an untracked file and an acquisition all
  reach the gate).

### #2128 — `harvest_kg_factors` judges the SERVED factor against the label's stated mass (Group 3, report only)

- **Reconcile.** Open.  At base `kg_survey_off_label` (#1436) judges only
  the survey's own line total (`Quantity_kg`, layer `survey_kg`) against the
  mass the unit's label states; a factor served by `reported`, `shipped`,
  `survey_median` or `inferred` was never compared with the label.  The
  Uganda rulings lane stopped U8 (#2129) on exactly this disagreement (46 of
  138 2009-10 Q6d reports pass `_screen_reported_factors` while more than 10x
  from the stated mass) and asks the maintainer whether to add a screen rule;
  its branch adds no label-mass column or attr (`git diff
  04325397a...origin/sweep/uganda-rulings-20261220 -- transformations.py`:
  two `volume_as_mass` docstrings only), so nothing here duplicates it.  This
  column is the measurement that question needs.
- **Idiosyncrasy.** A unit label can state its own mass (`Sack (100 kgs)`,
  `Basket (2 kg)`, `Gram`) while the ladder serves the row a factor from a
  higher layer that contradicts it: Uganda's `Gram` beside a reported 100 kg
  per unit (the issue: 14 of 22 Gram lines).  A volume label (`Litre`, `Tin
  (20 lts)`) states no mass; an unsized container (`Sack`) states nothing.
- **Done (reuse, no new rule).** The label's mass is
  `_seeded_kg_factors(df, volume_as_mass=False)` (KNOWN_METRIC plus the
  label parser, mass only, no declaration), the band and record are
  `_survey_kg_off_label`'s (0.1x-10x, `{band, sized, low, high, by_wave}`)
  plus `by_source`.  Three columns appended to the factors frame (`kg_label`,
  `kg_label_ratio`, `kg_used_off_label`) and `attrs['kg_used_off_label']`.
  Rows `survey_kg` serves are left to `kg_survey_off_label` (no row judged
  twice); a missing-unit sentinel is not judged.  No factor, layer or served
  quantity moves; the column-list pin in `tests/test_crop_kg_factor.py`
  gains the three names.
- **Census** (`fw-g3census2-f187d12`: one warm private root, base
  `04325397a` then head with the three patches; 16 crop countries,
  GhanaLSS has no `u`): the factor frame's original columns, the
  `kg_per_unit` sum, the source counts, `kg_survey_off_label` and the whole
  `harvest_kg` output are identical base and head in all 15.  332,496 rows
  judged (a served factor beside a label stating a mass); 198 off the label,
  all on the `reported` layer: Uganda 161 (137 low, 24 high: `Sack (100 kgs)`
  74, `Sack (120 kgs)` 46, `Gram` 15, `Sack (50 kgs)` 13, ...), Burkina Faso
  37 low (`Sac gros (100kg)` 32, `Sac moyen (50kg)` 5).  None elsewhere.
- **Residuals (drafted below).** `harvest_kg` does not carry the factor
  frame's attrs onto its output, so the record is reached through
  `harvest_kg_factors`; Metrology does not surface it; a screen rule is the
  Uganda lane's §6 question, not this item.  The issue's second count (raw
  Q6d, 232 of 28,728 pairs) is about a factor the ladder does not serve:
  since the Uganda lane's `7a0650200` (U8, ruling G5) 2009-10's Q6d is
  `KgFactor_raw`, which no kg rung reads, and a static test there forbids a
  rung naming it; judging it against the label needs its own diagnostic or
  a ruling.

### #2084 — `median_price` / `own_price` report donors whose amount is itself an estimate (Group 3, report only)

- **Reconcile.** Open.  #2147 keeps out of the purchase-gap donors every
  purchase whose `Derivation` marks an amount estimated from other households,
  a suspect lot or a withheld value (`PURCHASE_GAP_DONOR_CLASSES`,
  `_purchase_gap_donors`).  The two non-purchase rungs still take every
  usable purchase as a donor.
- **Idiosyncrasy.** Several countries serve purchases whose `Expenditure` is
  a registered estimate (Niger `flagged-purchase-local-median`, the EHCVM
  7-day last-purchase value), so a produced or gifted row priced from them is
  an estimate of an estimate, and nothing said so.
- **Done (reuse).** The classification is `_purchase_gap_donors`, the same
  predicate and classes the purchase-gap rung uses.  For each rung that ran,
  `attrs['valuation_prior_donors']` = `{provenance, non_donor_classes,
  donor_rows, prior_rows, prior_by_key, <rung>: {valued,
  from_cell_with_prior, all_prior, amount_from_cell_with_prior}}`, counted on
  the cell that priced each row (only usable donors count, so a prior
  purchase with no unit value is not a donor); `provenance: 'unknown'` and
  `None` counts without a `Derivation` column.  `valuation_support` gains
  `donor_prior_assignments` (prior donors in the cell that priced the row).
  `food_expenditures_from_acquired` carries the record.  No value moves;
  withholding is §6 Q-2084.
- **Census** (`fw-g3census2-f187d12`, 22 food countries,
  `food_expenditures(basis='total', valuation=...)`): every frame identical
  base and head (rows, fingerprint, sums).  Only Niger serves prior-estimate
  purchases: 9,355 of 434,006 donor rows (each carries both
  `flagged-purchase-local-median` and `computed-last-purchase-quantity`).
  `median_price` values 32,550 rows, 5,195 from a cell holding one (41 from
  a cell of nothing else), 7,596,324.1 FCFA; `own_price` values 1,305, all
  64 from such a cell are from a cell of nothing else, 243,425 FCFA.  Eleven
  countries report 0; eight carry no `Derivation` column in `food_acquired`
  and report `provenance: 'unknown'` (Cambodia, Ethiopia, EthiopiaRHS,
  GhanaSPS, Guatemala, Panama, Serbia, Uganda); Nepal (`cluster_features`)
  and Peru (`food_acquired`) raise "no configured wave source or country
  builder" base and head.
- **A pin moved.** `test_purchase_gap_valuation.py::TestExistingRungsUnchanged`
  pinned the attrs of an existing-rung call to three keys ("no new attrs
  key"); it now names the fourth.
- **Residual, superseded.** The issue's opt-in comparison that withholds
  these donors from price estimation was §6 Q-2084; the ruling made the
  withholding the default (next bullet), so the drafted residual issue is
  withdrawn.
- **Ruling Q-2084 (b), `a44b3d64d` (one commit; cherry-picks cleanly onto
  `0cf0cb1c0` + `7045ca0a7`, and the picked result merges cleanly with every
  lane tip).**  `median_price` and `own_price` price from the pool less the
  rows `_purchase_gap_donors` withholds (`rung_pool`), the Derivation half of
  the gap rung's donor rule only: a purchase Site Q flags still donates to
  these two rungs (R11 is the gap rung's).  No `Derivation` column: nothing
  withheld.  The record keeps its name, `valuation_prior_donors`, with its
  fields renamed `withheld_rows`, `withheld_by_key`,
  `from_cell_with_withheld`, `amount_from_cell_with_withheld`; `all_prior`
  is gone (such a row is no longer priced by that rung).
  `donor_prior_assignments` keeps its name and counts the purchases withheld
  from the chosen cell.  Not in the record: the rows a rung leaves unvalued
  because every donor was withheld (the census counts them).
  - **Measured** (`fw-q2084b-de7cdc5`, warm root `fw-headfood-5c83100`, base
    `0cf0cb1c0` + `7045ca0a7` against the same plus the change,
    `food_acquired_valued` and `food_expenditures(basis='total',
    valuation=...)`): only Niger moves, all 2018-19; 19 food countries
    frame-equal (57 of 57 cells); Nepal and Peru build none.
    `median_price`: 1,224 rows, 1,220 repriced (median |log ratio| 0.105)
    and 4 left unvalued, rows 428,638 -> 428,634, XOF 480,650,241 ->
    480,475,428.  `own_price`: 64 rows left unvalued, 397,404 -> 397,340,
    XOF -243,425.  `('own_price', 'median_price')`: 1,212 rows (the 64 fall
    to `median_price`, 16 at another price and, by the counts, 48 at the
    same; 4 left unvalued), XOF 481,209,489 -> 480,836,674.  Bounded by the
    base record (5,195 and 64).  **The issue's own sensitivity agrees
    exactly:** 1,220 repriced, 4 losing coverage, XOF 173,613.19 + 1,200.00
    = 174,813.19, the change measured here.
  - Hashes 0 of 559 / 2,345 / 45 / 38.  Tests: 408 passed, 2 skipped on the
    warm root (purchase-gap incl. delivered, #2084, food_audit, #2038,
    coverage); 259 passed at the branch head (`fw-q2084m-de7cdc5`).
    Mutants M2084g (own_price fed the full pool), h (median fed the full
    pool), a2, b2, d, e2 (the pre-ruling `usable & prior`), j, k (nothing
    withheld) killed; M2084f survives, equivalent as before.
  - Docs: AGENTS.md purchase-gap paragraph; Niger CONTENTS.org dated entry.
- **`af1997cd9` (docs only, superseded).**  Said in the code and docstrings
  that a purchase Site Q flags still donates to these two rungs, "with the
  maintainer".  Not carried onto `framework-g123`, and its text is replaced
  by the next bullet.
- **Ruling Q-2084, the full donor rule, `7a3bf9569` (group 4).**
  `food_acquired_valued` computes the Site Q flags once (both tails of
  `PURCHASE_GAP_WITHHELD`, `quantity_audit.implausible_quantities`) when the
  gap rung or a non-purchase rung runs; `rung_pool` = pool less the
  Derivation half (where `Derivation` exists) less the flagged purchases.
  The record gains `donors_excluded_implausible_quantity` (a purchase
  withheld on both counts is counted once, under its key, as R11 counts it);
  without `Derivation` it is numbers, not `None` (`provenance: 'unknown'`,
  `withheld_by_key: None`).  `donor_prior_assignments` counts withheld
  purchases for either reason.
  - **Measured** (`fw-q2084s-5f00a1c`, warm root `fw-headfood-5c83100`;
    base `5569ab5b8` + `af1997cd9`, i.e. ruling (b), against the same plus
    the change; `census2084b.py` / `compare2084b.py`, 20 food countries x
    `median_price`, `own_price`, both).  What moves beyond the Derivation
    half:

    | country | Site Q withheld | `median_price` repriced (fe total change) | `own_price` left unvalued (amount) |
    |---|---|---|---|
    | Tanzania | 181 | 798 (-264,343) | 2 (1,800,001) |
    | Guatemala | 72 | 627 (+7.43) | 1 (600) |
    | Ethiopia | 124 | 513 (+2,560) | 3 (37.41) |
    | Malawi | 508 | 421 (+37,487) | 2 (180,001) |
    | Panama | 66 | 264 (-0.84) | 1 (0.0016) |
    | Nigeria | 128 | 149 (-34,964) | 3 (158.60) |
    | Mali | 31 | 43 (+961) | 1 (18.92) |
    | GhanaSPS | 18 | 6 (+10.75) | 0 |
    | GhanaLSS, Niger, Cambodia, Uganda, Burkina Faso, Togo | 206, 203, 17, 7, 1, 1 | 0 | 0 |
    | Benin, Cote d'Ivoire, EthiopiaRHS, Guinea-Bissau, Senegal, Serbia | 0 | 0 | 0 |

    1,563 withheld in 14 countries; 2,821 repriced, none left unvalued, by
    `median_price` (median |log ratio| 0.002 Panama to 0.087 GhanaSPS); 13
    left unvalued by `own_price`, which fall to `median_price` under the
    tuple `('own_price', 'median_price')`; the tuple moves Tanzania 792
    rows, Guatemala 528, Ethiopia 508, Malawi 404, Panama 223, Nigeria 146,
    Mali 22, GhanaSPS 4 (the 13 among them, the rest repriced in place;
    none left unvalued).  37 of 60
    (country, valuation) frames equal; every unmoved row identical, value and
    source.  Niger's `withheld_rows` 9,558 = 9,355 (Derivation) + 203.
    Nepal and Peru build no `food_acquired`.  Amounts in local currency.
  - Hashes 0 of 559 / 2,345 / 45 / 38 (`hashcmp.txt`).
  - Tests: 445 passed, 2 skipped (warm root; purchase-gap incl. delivered,
    #2084, valuation_support, last-purchase, influence, #2038, coverage,
    #1493).  Mutants killed: M2084s1 (Site Q withholding removed), s2 (its
    count zeroed), s3 (high tail only; killed by a gap-rung test, as the
    gap rung reads both tails from the same dict), s4 (count taken on the
    pool, so a doubly-withheld purchase counts twice), s5 (no-Derivation
    record forced `known`), g and h (own_price / median_price fed the full
    pool).
  - Docs: AGENTS.md (purchase-gap paragraph), Niger CONTENTS.org (the
    entry's heading, and a ruling paragraph after the (b) measurements),
    and `docs/guide/country.md`'s Niger passage, which described the
    pre-ruling donor groups in the present tense (written at base,
    `e96540ae0`; stale since (b), so #2213 carries it unchanged).
  - Per-country CONTENTS entries for the eight moving countries were not
    written at first (a framework rule on an opt-in `valuation=`, recorded
    in AGENTS.md like R11 before it).  **Done 2026-12-21, at the
    coordinator's call:** one dated entry per country moved by either
    rule, with both rules' counts (each against its own base; they
    overlap, so they do not add): Ethiopia, GhanaSPS, Guatemala, Malawi,
    Mali, Nigeria, Panama, Tanzania, and Cote d'Ivoire (recipient rule
    only).  Niger's existing entry gained the recipient paragraph in the
    Q-2084r commit.  Placed after each country's 2026-12-11 #828 entry
    (Tanzania: after its #1993 entry, whose exposure table the recipient
    rule moves); GhanaSPS, Guatemala and Panama at the end of the file,
    which no lane edits; Cote d'Ivoire before its NSU-workbook entry,
    because `ehcvm-b` appends at its end.
  - **Wider tests, after the commit.**  The run above was the (b) list.  The
    food-valuation files it lacked (`fw-val2-21c7c71`, head `21c7c7172`,
    on the Q-2104 candidate's root: `test_median_price_valuation`,
    `test_own_production_valuation`, `test_gh1993_tanzania_food_totals`,
    `test_gh1210`, `test_gh1442`, `test_gh1983_mali_food_live`,
    `test_community_prices_variety`, `test_gh1254`, `test_gh1093`,
    `test_gh1698`): 415 passed, 1 failed.  The failure is a served-value
    pin the rule moves as measured: `test_gh1983_mali_food_live` pins Mali
    2014-15's Feature `median_price` total, 253,255,290.16 ->
    253,256,251.59, XOF +961.43, the census's Mali change exactly.  Pin
    moved with the reason (`9607a78bb`); passes (`fw-mali1983-1183a9b`).
  - **Another lane's pin moves (not on this branch).**  `mwe-followup`'s
    `tests/test_gh2085_current_area_support.py::test_malawi_2024_retained_panel_prices_from_other_districts`
    pins Malawi 2024-25's v-level IHPS valuations.  This head merged with
    that lane's tip `c88401677` (a scratch merge on the node, not
    published; `fw-x2085-1183a9b`): 84 passed, that test failed, rows 1,694
    and households 889 still equal, MWK 7,450,487.98 -> 7,451,735.48.
    Attribution (`fw-x2085b-9607a78`): the same merge with `7a3bf9569`
    reverted reads 7,450,487.98 again, so the full donor rule is the whole
    of it (+MWK 1,247.50).  Everything else the test pins is unchanged with
    and without it: 1,694 rows, 889 households, District 201 elsewhere (123
    households, MWK 351,389.87), Region 46 (27, MWK 98,682.92).  Whichever
    of the two PRs merges second moves the one number, 7450487.98 ->
    7451735.48.
    **Superseded by Q-2084r (below):** with the recipient rule, the same
    merge (`313659f04` = the Q-2084r candidate + `c88401677`, scratch,
    `fw-q2084r-ef6d7be`) reads 1,693 rows (was 1,694), 889 households, MWK
    2,826,735.48 (-4,625,000: one v-level valuation of a candidate Site Q
    flags is withheld); District 201 elsewhere (123 households, MWK
    351,389.87) and Region 46 (27, MWK 98,682.92) unchanged.  So the pin
    to set at the merge of `development` is rows 1,693 and MWK
    2,826,735.48, not 7,451,735.48.
  - **Read-time cost** (`fw-t2084-21c7c71`, warm root, three runs each, base
    `5569ab5b8` + `af1997cd9` against the same plus the rule): the Site Q
    flags now run on every `median_price` / `own_price` call, as they
    already did on every gap-rung call.  `food_acquired_valued`, seconds:

    | country (rows) | `median_price` | `own_price` | predicate, both tails |
    |---|---|---|---|
    | GhanaLSS (5,328,568) | 30-33 -> 43-44 | 16.5-17.0 -> 26.5-26.8 | 6-7 |
    | Malawi (1,303,269) | 9.9-10.5 -> 12.1-12.5 | 5.1-5.2 -> 6.6-6.7 | 1.5-1.7 |
    | Uganda (356,836) | 2.5-2.6 -> 3.2-3.3 | 0.9-1.0 -> 1.5 | 0.3 |
    | Tanzania (319,477) | 2.3 -> 2.7 | 1.0-1.1 -> 1.2-1.3 | 0.25 |

    The added time is larger than the predicate's own (GhanaLSS +12 s and
    +10 s against 6-7 s); not traced.  Shared node, other steps running.
- **Ruling Q-2084r, the recipient side ("Blank and count, like R11",
  maintainer 2026-12-21; group 4).**  `food_acquired_valued`: when
  `own_price` or `median_price` runs, a candidate (produced or gifted, no
  amount, measurable) whose own quantity Site Q flags, by the same flags the
  donor rule computes (`quantity_audit.implausible_quantities` on the whole
  frame, both tails, a row claimed by the high tail first), is taken out of
  the candidates and left unvalued.  Each rung's offer for it is still
  computed, so the amount withheld is the first offer in the caller's
  order.  Disclosed as R11 discloses gaps: `valuation_withheld` (now on
  every call that runs a non-purchase rung, not only the gap rung; NA where
  nothing is withheld), `valuation_sources['candidates_quantity_implausibly_high'
  / '_low']` (disjoint from the unit count), and
  `attrs['valuation_withheld_candidates']` = `{reason: {rule, rows,
  priceable, amount, rungs, by_source, by_key}}`, carried by
  `food_expenditures`; the total-basis coverage gains
  `withheld_quantity_implausibly_*` per role; `valuation_support` marks the
  rows (`valuation_status`), via `_Support.withhold`, so its own level check
  still agrees.  The doc_parts sentence and data-methods.md say so.
  - **Measured** (`fw-q2084r-ef6d7be`: a FRESH private root built cold by
    the base arm `ef6d7bbe4`, read by the candidate = base plus the change;
    `census2084r.py` / `compare2084r.py`, 22 food countries x `median_price`,
    `own_price`, both, `food_acquired_valued` and
    `food_expenditures(basis='total')`; the base records of 14 countries
    were re-taken warm on the same root after a walker bug in the census
    script, `fw-q2084rb*`).  Every withheld row reconciles: the attrs amount
    equals the served loss, and no other row moves.

    | country | withheld (high / low) | `median_price` left unvalued (fe change) | `own_price` left unvalued (fe change) | tuple fe change |
    |---|---|---|---|---|
    | Tanzania | 82 (30 / 52) | 82 (-162,862,911.81) | 4 (-987,448.33) | -162,571,407.47 |
    | Malawi | 66 (32 / 34) | 64 (-32,372,953.93) | 6 (-6,806,850) | -29,754,802.72 |
    | Mali | 25 (25 / 0) | 24 (-29,628,444.29) | 6 (-4,740,000) | -31,121,777.62 |
    | Niger | 8 (8 / 0) | 8 (-4,911,300) | 1 (-1,100,000) | -5,011,300 |
    | Nigeria | 180 (12 / 168) | 179 (-1,973,699.89) | 10 (-1,564,337.32) | -2,194,247.05 |
    | Ethiopia | 36 (24 / 12) | 32 (-902,034.03) | 0 | -902,034.03 |
    | Panama | 20 (9 / 11) | 20 (-39,242.54) | 0 | -39,242.54 |
    | Guatemala | 42 (2 / 40) | 42 (-16,588.03) | 5 (-0.18) | -16,588.03 |
    | Cote d'Ivoire | 2 (0 / 2) | 1 (-2.50) | 0 | -2.50 |
    | GhanaLSS, Uganda | 1 each, high, unpriceable | 0 | 0 | 0 |
    | Benin, Burkina Faso, Cambodia, EthiopiaRHS, GhanaSPS, Guinea-Bissau, Senegal, Serbia, Togo | 0 | 0 | 0 | 0 |

    463 withheld in 11 countries; `median_price` leaves 452 unvalued that it
    had priced (9 countries), `own_price` 32 (6).  Local currency.  Nepal
    and Peru build no food.  The per-wave counts are in each moved
    country's CONTENTS.org (next commit).
  - Hashes 0 of 559 / 2,345 / 45 / 38 (base against candidate, fresh root).
    `gen_data_method_docs.py --check` passes at the candidate.
  - Tests (`fw-q2084r-ef6d7be`): the #2084, purchase-gap, valuation_support,
    coverage and api files, 332 passed, 2 skipped; the 14-file valuation
    list, 770 passed, 2 skipped; the 21-file food list, 964 passed, 2 failed,
    both served-value pins the rule moves, re-measured base and candidate on
    the same root (`fw-pins2084r-ef6d7be`) and moved with the reason:
    `test_gh1983_mali_food_live` (Mali 2014-15 Feature `median_price` total:
    108,528 -> 108,506 rows, XOF 253,256,251.59 -> 223,627,807.30, the
    census's Mali change exactly) and `test_gh1993_tanzania_food_totals`
    (the #1993 exposure table: 64,349 -> 64,271 priced Kg rows, 62,418 ->
    62,345 eligible, forward rows 21 -> 8, 13 of them Site Q high -> 0,
    reverse 24 -> 10, Q2b 2,358 -> 2,346, forward TZS 64.1 million -> 0.95
    million; now pinned `site_q_high == 0`).  Two pins changed by the
    ruling's own design, in `test_purchase_gap_valuation.py`: an existing
    rung's call now carries the `valuation_withheld` column (all NA) and the
    `valuation_withheld_candidates` record (0 rows per tail).
  - Mutants, all killed: M2084r1 (candidates not narrowed), r2 (the per-tail
    mask over every candidate), r3 (over non-purchases regardless of
    eligibility), r4 (`_Support.withhold` a no-op), r5 (the amount taken from
    the last offer, not the first), r6 (coverage count zeroed), r7 (the
    record not carried by `food_expenditures`), r8 (one count for both
    tails), r9 (amount zeroed), r10 (`valuation_withheld` misses the
    candidates).
  - Read-time cost: not timed.  The flags are the ones the donor rule
    already computes on every such call; the added work is one offer per
    withheld row.
  - **Limit, not like R11: a multi-country `Feature()` does not carry the
    count for every country.**  R11's counts reach a `Feature` result for
    every country, through `food_purchase_coverage`'s `after_valuation`
    block.  The recipient counts ride on `attrs['valuation_sources']` and
    `attrs['valuation_withheld_candidates']`, which `feature._ATTRS_CARRIERS`
    does not carry (nor `valuation_prior_donors`, since Group 3), and on the
    total-basis coverage record, which exists only for the reviewed cells
    (`_food_expenditure_coverage._REVIEWED_SOURCES`).  Measured on the warm
    root (`fw-featvis-19c0cfa`, `fw-featvis2-19c0cfa`, at `19c0cfae0`,
    `basis='total', valuation='median_price'`): a ONE-country `Feature`
    keeps every attr (a one-frame concat has nothing to disagree with), so
    Guatemala's `valuation_sources` reads 2 high / 40 low there as on a
    `Country` call; `Feature(['Guatemala', 'Tanzania'])` drops
    `valuation_sources`, `valuation_withheld_candidates` and
    `valuation_prior_donors`, keeps `food_purchase_coverage` for both, and
    keeps `food_expenditure_coverage` (with the per-role
    `withheld_quantity_implausibly_*` counts) for Tanzania only.  So on a
    pooled result the count is visible for the reviewed countries
    (Ethiopia, Malawi, Mali, Niger, Nigeria, Tanzania) and not for
    Guatemala, Panama, Cote d'Ivoire, GhanaLSS or Uganda.  Closing it is
    one `_AttrsCarrier` entry (read path, 0 hashes); not built, for a
    ruling.  The guide (after the Tanzania snippet) and the AGENTS.md
    Q-2084r sentence now say so, so neither implies R11's carriage.
    **Ruled 2026-12-21 (Q-2084r-F, maintainer: "add the carrier"); built,
    see "Ruling Q-2084r-F" below.**
  - Cross-lane: `mwe-followup`'s #2085 pin (Malawi 2024-25 v-level
    valuations) reads 1,693 rows and MWK 2,826,735.48 with this change
    (scratch merge with `c88401677`: that test fails on the pin, 84 others
    in the two files pass); see the full-donor-rule bullet above.

### #2032 — `Feature`'s common-grain sum names the keys that paired across rows (Group 3, report only)

- **Reconcile.** Open.  `_collapse_duplicate_index` sums the additive
  measures after `_harmonize_country_frame` drops an undeclared level
  (`visit`, `passage`); totals are right, but a group whose quantity came
  from one row and amount from another becomes a pair no respondent gave.
- **Idiosyncrasy.** Multi-visit food modules (Niger ECVMA passages, the
  #1997 two passages) record a bill in one visit and a quantity in another.
  Under `units='iu'` Feature keeps `visit` as a column and sums nothing, so
  no record arises there.
- **Done.** `attrs['common_grain_pairing']` on the collapsed country frame
  (`groups_summed`, `quantity_with_amount_only`, `pair_with_partial`,
  `by_wave`, the first 50 disjoint keys, `keys_truncated`, `levels`; absent
  when no group had two rows), and on the `Feature` result as `{kept
  country: record}`.  Totals, rows and values unchanged.
- **Census** (`Feature('food_acquired')([c])`, 22 countries, base and head
  identical frames): three countries sum groups.  Burkina Faso 161,266
  groups summed, 27 pairing a quantity-only row with an amount-only row, 170
  mixing a full pair with a partial row, all 2014; GhanaLSS 1,081,487, 0, 3
  (2016-17); Niger 56,988, 0, 4 (2011-12 3, 2014-15 1).  No record elsewhere.
- **A pin moved.** `test_gh1499_numeric_additive.py` pinned
  `out.attrs == before.attrs` on the Feature route; it now excludes the new
  key.
- **Residual.** No fitting caller reads the record: `Metrology.capeau_dercon`
  on such a frame still fits the paired rows, and the issue's fit-level
  tests (fitted price and memberships) are not written.  Drafted below as
  "Addresses #2032".

### #2012 — `to_parquet` stores an all-bool object column as `boolean` (Group 4, re-warm)

- **Reconcile.** Open.  `to_parquet` turns every non-index object column into
  text (`astype(str)`, the #645 mask keeping the nulls), so a flag joined onto
  rows that lack it (object: `True`/`False`/`None`) is written `'True'` /
  `'False'` and reads back as strings; `x.eq(False)` matches nothing.  The
  Country API repairs a canonical bool column on read (`_STR_TO_BOOL`);
  undeclared columns, the Wave API and direct `get_dataframe` readers were
  not repaired.  No lane branch edits the loop (merge-tree below).
- **Idiosyncrasy.** `reset_index` already turns an all-bool object index
  level into numpy `bool`; only a level holding a null reaches the object
  branch, so the index-level test uses `[True, False, None]` (the first
  version, without the null, failed unmutated in `fw-g4`).  In the data:
  Senegal's `plot_inputs` 2021-22 is built by `_/s16b_2021.py`, which sets
  the `*_unlisted` flags (`astype(bool)`); 2018-19 lacks them, so the
  country concat is object bools with nulls, the issue's shape exactly.
- **Done.** A non-index object column whose observed values are all Python
  or NumPy bools (`infer_dtype(skipna=True) == 'boolean'`) is stored as
  pandas `boolean`, nulls kept.  The strings `'True'`/`'False'`/`'None'`, a
  bool beside text or a number, an all-null column and every index level
  stay text.  The `_STR_TO_BOOL` comment no longer blames pyarrow: the text
  came from this writer; old parquets and text sources still need it.
- **Census at base** (`fw-allcensus-base`: `04325397a`, cold build of every
  table of all 38 countries with `to_parquet` instrumented, every write):
  the all-bool object columns are `shocks` `Affected*` in 36 wave writes
  across 12 countries (Benin, Burkina Faso, CotedIvoire, Ethiopia,
  Guinea-Bissau, Iraq, Malawi, Mali, Niger, Senegal, Tanzania, Togo) and in
  Uganda's country parquet, `plot_features.Irrigated` (China 1995-97,
  EthiopiaRHS 1994a), and Senegal `plot_inputs`' seven `*_unlisted` flags
  (country parquet: `s16b_2021.py` sets them for 2021-22 and 2018-19 lacks
  them, so the concat is object).
- **Served change** (pre `f187d12`+Group 3 against post, private roots,
  cold then warm; `fw-cmp2012a`, `fw-cmp2012b`, `fw-cmp2012c`): the Wave API
  serves those columns as `boolean` instead of `string`, with the same
  values and nulls (text of each value and null count identical); the
  Country API is unchanged for every `shocks` and `plot_features` cell (the
  canonical bool cast already applied), Uganda's country-parquet `Affected*`
  included.  One Country cell changes: Senegal `plot_inputs`' seven
  `*_unlisted` flags are undeclared, so a warm read served them as `string`
  (`eq(False)` matched 0 of the 9,368 answers, all `False`) and now serves
  `boolean` (matches 9,368; 9,916 nulls both sides, 19,284 rows).  A cold
  read was and is `object` bools: the cold frame is not the written one
  (#2031).  Recorded in `Senegal/_/CONTENTS.org` (dated entry after the
  GH #1483 section, added in the closing ledger commit).
- **Hash.** `to_parquet` is in every build fingerprint by design:
  559 / 2,315 / 45 / 21 of 559 / 2,345 / 45 / 38 against Group 3
  (`fw-g4b` `hash-2012a`); rides #2155's corpus-wide re-warm.
- **Tests.** `tests/test_gh2012_bool_object_roundtrip.py` (the issue's
  example, NumPy bools beside `pd.NA`, text and mixed columns, an all-null
  column, an object bool index level with a null); with the writer and cache
  suites 718 passed, 2 skipped (`fw-g4b`, `-n 4 --dist=loadfile`).  Mutants
  M2012a2 (no cast) and M2012b2 (index levels cast too) killed.

### #2083 — `to_parquet` keeps an all-number object column numeric (Group 4, re-warm)

- **Reconcile.** Open.  Mali EHCVM `cluster_features` GPS: after the #1983
  decode turns the labelled missing codes into nulls, `Latitude`/`Longitude`
  are floats and nulls in an object column, which the writer stored as text,
  so the Wave API served strings cold and warm (362,183 and 6,119 answers);
  Country and Feature cast the canonical float.  The coordinator asked
  whether #2012's fix should also cover numbers.  The EHCVM-A lane fixed the
  Mali instance with a wave hook (`e413b640a`); merge-tree against it is
  clean, and the hook becomes redundant without conflicting.
- **Idiosyncrasy.** `reset_index` makes an all-number object index level
  numeric unless it holds `pd.NA` (`None` gives `float64`), so the index
  test uses `[101, 102, pd.NA]`; its first version used `None`, failed
  unmutated (`fw-g4b`), and is fixed (`fw-g4c`).  In the data: Mali's
  roster mixes EAC-I (2014-15, 2017-18) and EHCVM waves, and
  `Mali/_/CONTENTS.org` ("Roster cache scalar types", 2026-10-15) records
  `MonthsSpent` as strings, floats and integers by wave, `object` cold and
  `string` warm; this change supersedes that table (dated entry added).
  Mali's EHCVM GPS files carry labelled missing codes (#1983) that the
  decode turns into nulls, leaving floats in an object column.
- **Decision (Q-2012, at the coordinator's request).** Included, as its own
  commit, so it can be reverted alone: a non-index object column whose
  observed values are all integers is stored `Int64`, all floats (or
  integers beside floats) `float64`, when the dtype holds every value
  exactly.  Text that spells a number (`'3'`), a number beside text, an int
  past int64, an int past 2**53 beside floats, and every index level stay
  text.  The scope rule is the issue's: a cached read gives what an
  uncached read gives.
- **Census at base** (same run): no identifier and no index level is
  all-number.  All floats: Mali 2018-19 and 2021-22 `cluster_features`
  `Latitude`/`Longitude` (366,639 rows, 362,183 numbers; 6,143, 6,119);
  Tanzania `food_acquired.Expenditure` (wave writes 2008-15, 2019-20,
  2020-21; 178,791, 12,808 and 60,010 numbers).  All integers:
  `household_roster.Age` (GhanaLSS 1987-88, Mali 2014-15 and 2017-18), Mali
  2014-15 `MonthsSpent`, GhanaLSS 1991-92 `housing.Rooms`.  No value past
  2**53.  The key-like object columns (`sample.v`, `District`, `strata`)
  are `mixed`/`mixed-integer` (47 columns) and stay text.
- **Served change** (same runs): the Wave API serves those columns as
  `float64` / `Int64` instead of `string`, every value equal as a number and
  every null kept.  The Country API changes in one cell: Mali
  `household_roster.MonthsSpent` (undeclared) is `Float64` cold and warm
  (was `object` cold, `string` warm: #2031's Mali instance), 220,732 rows,
  43,823 null both sides, the 176,909 numbers equal (sum 2,085,227 both
  sides); `household_characteristics` frame-identical (Mali, GhanaLSS);
  Mali `cluster_features` and GhanaLSS `household_roster` unchanged.
  Tanzania `food_acquired.Expenditure` (every wave) and GhanaLSS 1991-92
  `housing.Rooms` change only at the Wave API (`float64`, `Int64`); their
  Country frames are unchanged (declared `float` / `int`).  Recorded in `Mali/_/CONTENTS.org` (dated entry under the
  2026-10-15 roster-cache section).
- **Cache transition** (`fw-trans2083`, the issue's "test the transition
  from existing caches"): the post code reading the warm root the pre side
  built (text-typed parquets, every hash stale) rebuilds on the first read
  and serves what a fresh post root serves, first read and warm: Country and
  every Wave frame, and the parquet schemas, for Mali `household_roster`,
  Mali `cluster_features` and Benin `shocks`.
- **Hash.** Every hash moves again (559 / 2,315 / 45 / 21 against #2012,
  `hash-2083`); same re-warm.
- **Tests.** `test_numbers_with_nulls_read_back_as_numbers`, the text and
  mixed cases (`['1','2.5',None]`, `[1,'2',None]`, `[2**53+1, 0.5, None]`,
  `[2**70, 1, None]`), `test_an_object_number_index_level_stays_text`.
  With the writer and cache suites 724 passed, 2 skipped (`fw-g4c`, `-n 4
  --dist=loadfile`).  Mutants M2083a (no number cast), M2083b (no exactness
  check: `2**53+1` beside a float), M2083c (index levels judged too) and
  M2083d (integers stored as `float64`) killed.  M2083c stops at the bool
  index test (`-x`), so the number index test's power is shown by M2083e
  (index levels cast to numbers only, bools still excluded): killed by
  `test_an_object_number_index_level_stays_text` alone, 14 passed unmutated
  (`fw-m2083e-d842f3b`).
- **Not done (residual).** A number beside label text the decode does not
  know stays text, by design (the issue's synthetic reproducer patches the
  reader so `"missing"` is never decoded).  #2031's other instances
  (`interview_date`'s `visit` level, Malawi `plot_inputs` `ag_h*` text
  columns) are untouched.

### #2030 — `get_dataframe(columns=)` for Stata (Group 4, re-warm)

- **Reconcile.** Open.  Malawi 2016-17 `Cross_Sectional/ag_mod_d.dta`
  cannot be read whole (a latin-1 byte in the free-text strL `ag_d55_2oth`,
  `Malawi/_/CONTENTS.org`); `malawi.read_module_d_columns` reads chosen
  columns from the L1 blob with pyreadstat, outside `get_dataframe`, so an
  independent check had no sanctioned route.
- **Idiosyncrasy.** pandas' `StataReader` decodes every strL (GSO) entry in
  `_read_strls` before any column selection, so `pd.read_stata(columns=)`
  cannot step round an undecodable strL; pyreadstat's `usecols` skips the
  unselected columns.  Probe on a strl118 fixture with one 0xE9 byte: pandas
  full read fails, pyreadstat full read fails, pyreadstat `usecols` without
  the column reads (ints stay int64), `usecols` with it fails.
- **Two routes measured.**  (a) `get_dataframe(..., columns=)`: every hash
  moves (559 / 2,315 / 45 / 21 against #2012 in the same step), because
  `get_dataframe` is in every build fingerprint; #2012 moves the same set in
  the same re-warm, so the marginal cost is nil only if the two ship
  together.  (b) promote the Malawi helper into `local_tools` unwired: 0
  hashes, but it bypasses resolution, the in-tree refusal, the missing-code
  decode and Site R, which the issue asks to keep.  Picked (a).
- **Done.** `columns=` (distinct non-empty names; not with
  `categories_only`; `stata_missing_map` keys must be among them; Stata only,
  refused for `.DAT`/`.DCT` and other formats).  The pandas route reads and
  then selects; where pandas cannot decode, `_read_stata_columns` reads the
  requested columns with pyreadstat (`usecols`), after checking the file's
  metadata, so an absent column is a `KeyError` naming it and a requested
  undecodable column is still a `ValueError`.  Resolution, decode, receipt
  and audit are the full read's.  `malawi.py` is not edited (brief):
  migrating its readers is a Malawi re-warm, left as a residual.
- **After.** On the real `ag_mod_d.dta` (L1 blob, private root),
  `get_dataframe(columns=cols)` is frame-equal to
  `malawi.read_module_d_columns` for the labor columns the file carries; the
  helper silently skips a requested column the file lacks (one of the
  labor test's eleven), where `get_dataframe` raises `KeyError` naming it
  (`fw-g4d`).  A full read and a read naming the free-text strL still raise
  the decoding `ValueError`.  `columns=None` takes the unchanged path: the
  reader suites (sniffing, cp1252, scoped `stata_missing_map`, `.DAT`/`.DCT`,
  missing codes, local-source and in-tree policies, the #2024 blob, Site R,
  EHCVM reader callers) pass, 316 with the first test version (`fw-g4`).
- **Hash.** 559 / 2,315 / 45 / 21 against #2012 in the same step (`fw-g4`,
  `hash-2030` against `hash-2012`; the set #2012 moves); the promotion
  variant measured 0 (`hash-2030alt`).
- **Tests.** `tests/test_gh2030_stata_columns.py`, 16 passed (`fw-g4d`,
  `-n 2 --dist=loadfile`): a `strl118` fixture with an undecodable
  unrequested strL, requested order, an absent column (both routes), the
  undecodable requested column, path and stream, the decode and Site R still
  running, the argument refusals, and the Malawi comparison.  Its first
  version asserted the helper returns every requested column, which it does
  not (it skips the absent one); fixed.  Mutants M2030a-f killed (each by a
  synthetic test, not the Malawi one).
- **Not done (residual).** `malawi.py`'s readers are not migrated (a Malawi
  re-warm).  Migrating them needs the file's column list first, since
  `get_dataframe(columns=)` refuses an absent column where the helper skips
  it; the residual says so.

### #2089 — `no_kg_factor.yml` is a country hash part (Group 4, re-warm)

- **Reconcile.** Open.  `_/no_kg_factor.yml` (#1042) is read at read time by
  `Country._no_kg_factor_cells` and is in no hash, which is right for the
  derived food tables (computed at read time).  But Uganda's `_/nutrition.py`
  calls the Country API at build time (`food_quantities()`), so the declaration
  is baked into `var/nutrition.parquet`, and a change to the file left that
  parquet `fresh`.
- **Idiosyncrasy.** Uganda `nutrition` (and only it, of the three declaring
  countries) reads the declaration at build time; GhanaLSS's `nutrition.py`
  calls the transform without `no_kg` and Niger has no `nutrition`.
- **Reproduced at base `04325397a`** (step `fw-2089-base`, private root,
  23,777 rows every read): built with the 12-cell declaration, Energy
  2,065,566,996.07 (105 s); the file removed, the warm read served the stale
  parquet in 3.7 s with 0 cells (Energy unchanged); a fresh root without the
  file built 2,073,949,903.97 (92 s).
- **Done.** `Country._no_kg_factor_hash_parts(cdir)` adds `cnokg=<file hash>`
  to the country hash parts where the file exists (nothing where it does not,
  so no other country's hash moves).  `AGENTS.md`'s #1042 cost sentence says
  so.
- **After, at head** (step `fw-g4-f187d12`, `nut2089.jsonl`): with the file,
  cold 85.6 s, Energy 2,065,566,996.07, 12 cells; without it, the warm read
  rebuilds (65.4 s) and serves 2,073,949,903.97, frame-equal to a fresh root
  without it (74.2 s); the file restored, the warm read rebuilds again (57.0 s)
  to the first frame.
- **Hash** (against #2030 in the same step): 75 of 559 `_table_cache_hash`
  (GhanaLSS 22, Niger 25, Uganda 28: every table of the three), 0 of 2,345
  wave, 0 of 45 btf, 0 of 38 fwimp.  Rides #2155's re-warm with #2012.
- **Residual: over-invalidation.** The issue asks that only affected caches
  rebuild.  Only Uganda `nutrition` bakes the declaration; the part moves
  every table of the three countries, so GhanaLSS and Niger re-warm for
  nothing on each edit of their file, and Uganda's 27 other tables too.
  Narrowing it to tables whose build reads the food API needs the
  per-table scoping `Wave._input_hash` does not have (AGENTS.md, Derived
  Values, "budget a full country re-warm").  Drafted as "Addresses #2089".
- **Tests.** `tests/test_gh2089_no_kg_factor_hash.py` (Uganda `nutrition`'s
  hash moves with the declaration, the part follows the file's presence and
  content, the declaring countries are the known three), with the
  #1042 / #1074 / #1509 / cache-hash / build-transform suites: 179
  passed, 4 skipped (`fw-g4`, `-n 4 --dist=loadfile`).  Mutants M2089a (no
  part), M2089b (a constant part) and M2089c (a part where the file is
  absent) killed.
- **Watch.** `test_the_declaring_countries_are_known` pins the three
  declaring countries; no lane branch adds or edits a `no_kg_factor.yml`
  (`git ls-tree` and `git diff` on all nine origin lane branches, the cache
  lane included: the same three, unedited).

## Verification (node runs; tests with `--dist=loadfile` and explicit `-n`)

Hash probes, every item against `fw-hash-base` (base `04325397a`, 559
`_table_cache_hash`, 2,345 `Wave._input_hash` (30 `None` both sides), 45
`build_transforms_fingerprint`, 38 `framework_imports_fingerprint`): **0 moved
of each, 0 errors**, for 2162, 2150, 1966, harness (1970+2039), 2145b, 2104,
2104b, 2092, 2157, 2038, 2038b and 2057 (the last at `14350ae5e`, so
cumulative for the branch to that commit).  Positive controls (each a no-op in a step clone, compared with the same
base): a line appended to `Togo/_/togo_shocks.py` moves 22 / 44 / 0 / 0
(Togo only; `fw-posctl-14350ae`); a statement in
`transformations.food_kg_factors` moves 75 / 503 / 0 / 3 (Ethiopia 25 / 125,
GhanaLSS 22 / 154, Uganda 28 / 224: the closure CLAUDE.md names); a statement
in `local_tools.df_data_grabber` moves 559 / 2,315 / 45 / 11
(`fw-posctl2-5ef0360`).  So each of the four probes sees an edit that
reaches it.

Group 3 (fw-g3b, three patches on `f187d123a`): 0 / 0 / 0 / 0 against base.
Controls (`fw-posctl3-f187d12`): a statement in `harvest_kg_factors` moves
0 / 0 / 0 / 0, and so do statements in `food_acquired_valued` and
`feature._collapse_duplicate_index` (see the item rows): none of the three is
in a build fingerprint, and no country or wave script calls them at build
time (`rg` over `countries/**/*.py`: `harvest_kg` appears only in comments
and in an `ethiopia.py` docstring), so 0 is the expected reading, not a hole
in the probe; the probe's own reach is the `food_kg_factors` control above.
Served values: `fw-hfood3-f187d12` (the three patches, in the warm root
`fw-headfood-5c83100` built at that commit, whose hashes equal base) against
`fw-extvals-base`: 532 of 532 food cells identical (22 countries,
`food_acquired` and six `food_expenditures` modes).  The crop, valuation and
`Feature` comparisons are in the item sections (`fw-g3census2-f187d12`).

| item | step | tests | mutants |
|---|---|---|---|
| #2162 | fw-2162-667a2d1 | 152 passed, 2 skipped, 1 xfailed, 18 errors (all in `TestQuantityRuleDelivered` fixtures: `make` OOM, Error 137, the step's memory); rerun of those 18 at 30G (fw-2162d2-667a2d1): 18 passed in 1,964 s | B, G killed; C survived, equivalent under pandas 3 (`astype(str)` keeps NA); C2, C3 killed (fw-2162c2) |
| #2150 | fw-2150-9c30387 | 51 passed | N1a, N1b, N1c, N2 killed |
| #1966 | fw-1966-1e732b6 | 215 passed; lint 6 passed | M1966a-c killed |
| #1970, #2039 | fw-harness-79cc0a4, fw-harness2-26bcfb7 | 1 failed (the #1906 pin of the old grade), fixed in `26bcfb7bd`; rerun 291 passed | M1970a-e, M2039a-c killed |
| #2145 | fw-2145-f3fccb2, fw-2145b-ba23084 | 224 passed; 13 passed | M2145a, b, d killed; c survived, killed after `ba230844d` |
| #2104 | fw-2104-973f0a6, fw-2104b-f4cf3ac | 3 failed (2 = the misdescribed summed-row test, corrected in `f4cf3ac11`; 1 = empty-root environment), 475 passed; rerun 131 passed | M2104a, b killed |
| #2092 | fw-2092-f74a034 | 5 passed (the three Uganda files at -n 3); lint 3 passed | M2092a, b killed |
| #2157 | fw-2157-377ccbc | 483 passed, 2 skipped, 1 xfailed | M2157a (`except Exception`), M2157b (no declared-AttributeError re-raise) killed |
| #2057 | fw-2057-14350ae | 601 passed, 2 skipped | M2057a, b killed |
| #2038 | fw-2038-cc699c2, fw-2038b-14350ae, fw-2110-b20da8a, fw-2024-9146ce9 | 4 failed (support tests pinning the refusal), fixed in `14350ae5e`; rerun 417 passed, 2 skipped | M2038a-c, e killed; d1 (the median rung's join unpatched) killed; d2 (the purchase-gap join) SURVIVED in fw-2110, no test told the two joins apart: test added in `7e9a9f4ec`, then killed (fw-2024) |
| #2110 | fw-2110-b20da8a | 423 passed (2110 file, 1276 x2, staged reacquisition, provenance, data_access) | M2110a-d killed |
| #2024 | fw-2024-9146ce9 (patch applied to `9146ce997`, = the #2024 commit) | 237 passed (2024 file, gh763, 1276 secondary fallback, 2110, 1051c, data_access, the 2038 pair) | M2024a (branch off), b (cache-containment check off), c (acquisition also served), d (`files/md5` layout ignored), e (a `.part` left) killed |
| #2128, #2084, #2032 | fw-g3-f187d12, fw-dbg2032b, fw-g3b-f187d12 (the three patches on `f187d123a`) | fw-g3: 11 failed, 1,174 passed: 7 `test_gh1499` Feature-route pins of `attrs == before` and 3 `TestExistingRungsUnchanged` pins of the attrs keys (both pins moved, below), 1 a test double that ignored `currency='index'` (its `visit` level was relabelled `currency`); rerun fw-g3b: 648 passed, 5 skipped | M2128a, b, M2084a-d, M2032a killed (fw-g3); M2032b-e killed in fw-g3b (b-c re-run because fw-g3's kills came from a test failing unmutated); M2084e (`usable & prior_s` -> `prior_s`) SURVIVED and is equivalent: `prior = pool & ~prior_donor`, the rung's price is `_pool_value / _pool_qty` masked to `pool` and passes no `weight_col`, so `prior` is a subset of `usable` on every input |

Group 4 (re-warm).  Hash probes in one step each, against the commit before
(`fw-g4`, `fw-g4b`): #2012 559 / 2,315 / 45 / 21 of 559 / 2,345 / 45 / 38;
#2083 the same again; #2030 the same again (its promotion variant: 0); #2089
75 / 0 / 0 / 0 (every table of GhanaLSS, Niger, Uganda).  Cumulative,
`hash-final` (the four on Group 3) against base: 559 / 2,315 / 45 / 21.
`to_parquet` and `get_dataframe` are in every build fingerprint by design,
so the controls above (`df_data_grabber`: 559 / 2,315 / 45 / 11) already
show the probe sees such an edit.  fwimp counts only countries whose
`_/*.py` import a closure reaching the edit: 21 here, 11 for that control.
All of it rides #2155's
corpus-wide re-warm.  Served values: the item sections (`fw-allcensus-base`
census; `fw-cmp2012a`, `-b`, `-c` pre against post on every censused cell,
cold and warm; `fw-trans2083` the cache transition; `fw-2089-base` and
`nut2089.jsonl` for Uganda `nutrition`).

Final head (`fw-final-d842f3b`, `d842f3b81`, every test file the lane
touched plus the writer, cache-hash, build-transform, reader and
missing-code suites, `-n 8 --dist=loadfile`): 1,319 passed, 3 skipped, 0 failed (the skips: Peru 1990 `EXPEND.SSP` blob not held; two purchase-gap cases that need `basis=total`).  Hash at head
against base: 559 / 2,315 / 45 / 21 (the Group 4 set; Groups 1-3 move none), and against `hash-final` (the patch stack the Group 4 measurements ran on) 0 / 0 / 0 / 0, so the test fixes and the Mali `CONTENTS.org` entry committed with #2083 move nothing (`CONTENTS.org` is in `_ORG_HASH_SKIP`).  The closing ledger commit (`cc8b7a824`) adds only this file and
`Senegal/_/CONTENTS.org`; the tests that read that file (`test_ehcvm_7day`
`TestRegistry`, with its CONTENTS pointer check over the eight EHCVM
countries, `test_notes`, `test_no_build_input_in_contents_org`) pass at it,
44 passed (`fw-contents2-cc8b7a8`); `CONTENTS.org` is in `_ORG_HASH_SKIP`,
as the 0-moved probe for Mali's entry shows.

**The whole branch against base, every table of every country** (base
`fw-allcensus-base` at `04325397a`, head `fw-allhead-d842f3b` at
`d842f3b81`, both on n0150 in fresh private roots, every `data_scheme`
table of all 38 countries with no kwargs, cold then warm; each column's
dtype, null count and a text fingerprint of its values, and each index
level's dtype and fingerprint; the fingerprint is an order-insensitive sum
of hashes, so "identical" means the same rows, dtypes, null counts and
value multiset per column and level, not a row-aligned frame comparison;
the Wave API, `Feature()` and kwarg modes are outside it, and the censused
cells had frame-level comparisons in `fw-cmp2012a`-`c`).  1,094 table
reads: 1,015 identical, 30
raise the same error on both sides (per pass, Nepal's nine "Could not
materialize" and Peru's six), 8 raise the same `FileNotFoundError` and
differ only in where the 600-character error text is cut, because the
root's path is one character longer (per pass, Armenia's roster and
characteristics, Nepal's `sample` and `assets`: no microdata), and 41
differ, every one attributed:

| change | reads | item |
|---|---:|---|
| `household_roster` `Age` values, and `household_characteristics` brackets, in Benin, Burkina Faso, CotedIvoire, Ethiopia, EthiopiaRHS, Guinea-Bissau, Mali, Niger, Senegal, Togo; household rows +2 Benin, +1 Guinea-Bissau, +1 Senegal | 40 (cold and warm) | #2057, its table above exactly |
| Mali `household_roster` `MonthsSpent` `object` (cold) / `string` (warm) to `Float64`, null count unchanged | in the 40 | #2083 |
| Senegal `plot_inputs` seven `*_unlisted` flags `string` to `boolean`, warm only, null count unchanged | 1 | #2012 |

Nothing else served moves: no other column, dtype, null count or row in
any table, cold or warm, including Uganda's `nutrition` (#2089 moves its
hashes, not its values) and every food table.  The censused cells that
the writer now stores numeric or boolean at the wave and country tiers
(Mali GPS, Tanzania `Expenditure`, the shocks flags, GhanaLSS `Rooms`,
`Age` at the wave tier) reach the Country API unchanged, because the
read-time cast of a declared column already served them typed.  So the
"one Country change each" claims in the #2012 and #2083 commit messages
hold for the whole corpus, not only the censused cells.

| item | step | tests | mutants |
|---|---|---|---|
| #2012 | fw-g4-f187d12, fw-g4b-f187d12 | fw-g4 (combined patch): the index-level test failed unmutated (`reset_index` makes a null-free bool level numpy `bool`), fixed; fw-g4b (bool only): 718 passed, 2 skipped | M2012a and M2012c killed in fw-g4; M2012b's kill there came from the failing test and is void; re-run as M2012a2, M2012b2 in fw-g4b: killed |
| #2083 | fw-g4b-f187d12, fw-g4c-0cf0cb1 | fw-g4b: 1 failed (the number index-level test, `None` makes the level `float64` before the writer), 723 passed; fixed (`pd.NA`), fw-g4c: 724 passed, 2 skipped | M2083a-d killed (fw-g4c, on the fixed file; M2083c by the bool index test, which passes unmutated); M2083e (numbers-only index cast) killed by the number index test (fw-m2083e-d842f3b) |
| #2030 | fw-g4-f187d12, fw-g4b-f187d12, fw-g4d-0cf0cb1 | fw-g4: 316 passed, 6 skipped, 1 failed (the Malawi test's import path); fw-g4b: the Malawi test failed (it asserted the helper returns every requested column; it skips the absent one), fixed; fw-g4d: 16 passed | M2030a-f killed in fw-g4, each by a synthetic test |
| #2089 | fw-g4-f187d12 | 179 passed, 4 skipped | M2089a-c killed |
| #2104 (Q-2104 (c)) | fw-q2104-cand-de7cdc5, fw-q2104t-5f00a1c | cand (28 files, cold root): 851 passed, 20 failed (the #1499 pins of the old re-derivation), 15 skipped; after updating #1499 and Mali #1594: 925 passed, 0 failed | M2104a-g killed |
| #2084 Site Q half | fw-q2084s-5f00a1c | 445 passed, 2 skipped (warm root) | M2084s1-s5, g, h killed |
| head `7a3bf9569` | fw-head2-7a3bf95 | 29 further files (grain collapse and contract, #323 country cases, #1455, Burkina 2014 passages, Niger second entries, kg inference, Tanzania legacy food, Nigeria food sources and conversion, EthiopiaRHS, unit sentinels, currency, panel id collisions, the Feature audit harness, purchase-gap, #2084, valuation support, purchase influence, #2057, derivations, schema consistency), on the Q-2104 candidate's root: 1,365 passed, 19 skipped (Uganda's replication package absent; country-specific cases; one basis case), 0 failed | |

| CONTENTS text at `7a3bf9569` | fw-notes-7a3bf95 | `test_notes`, `test_no_build_input_in_contents_org`, `test_metric_decimal_comma`, `test_no_c1_controls_in_curated_labels`: 158 passed; the EHCVM `contents_pointer` tests (8) and GhanaLSS 12B's (1) passed | |
| food valuation, the rest | fw-val2-21c7c71, fw-mali1983-1183a9b | 415 passed, 1 failed (Mali's `median_price` total pin, moved by the full donor rule as measured); with the pin moved (`9607a78bb`), passed | |
| generated `data-methods.md` | fw-docgen-b3fc9f7 | `1183a9b2d` hand-edited a GENERATED page (from `Country.__getattr__`'s `doc_parts`), so at `1183a9b2d`..`b3fc9f7f6` `gen_data_method_docs.py --check` fails, and with it `test_api_discoverability.py::test_generated_data_methods_page_is_current` (not in any run).  The same sentence moved into `doc_parts` (next commit): the generator then reproduces the committed page byte for byte, `--check` passes, `test_api_discoverability.py` 6 passed; hashes 0 of 559 / 2,345 / 45 / 38 | |
| cross-lane, `mwe-followup` | fw-x2085-1183a9b (scratch merge, unpublished) | 84 passed, 1 failed: #2085's Malawi 2024-25 amount pin (#2084 section) | |

The Q-2057 notes (`5f00a1cf1`) are CONTENTS.org text only.  The tests that
read CONTENTS.org text for the touched countries pass (row above).

### #2136 — Metrology anchor counts (Group 2): already resolved at base

- **Reconcile.** Landed in PR #2171 (merged, in base `04325397a`):
  `c2d00eac1` "Metrology: count the metric reports that tie each price and
  equivalent to kg or L (issue 2136)", then `aa6151ea0` and `6c846a6cc`.
  `_capeau_dercon._Solution.anchors` counts the admitted reports in a stated
  size of the standard unit per connected component; served as
  `price_anchor_n` (prices) and `factor_anchor_n` (conversions), beside the
  existing `*_places` / `*_periods` reach; documented in
  `docs/guide/metrology.md:188-209` and `docs/api/metrology.md:71-80`; tested
  by `tests/test_capeau_dercon.py:274-353` (the issue's three synthetic fits,
  the dropped single metric report, held-out reports, separate price and
  package components) and `tests/test_metrology_reader.py:436-457`.  Mass and
  volume are separate blocks (`_BLOCK` includes the standard `unit`).
  The issue is still open: close comment drafted (Drafts, below).  No code.

### #2110 — `data_access`: a denied or failed resources lookup is not a missing Stata zip (Group 2)

- **Reconcile.** Open; `_find_stata_zip_url` returned `None` for HTTP errors,
  transport errors, bad JSON and a successful empty search alike, and
  `get_data_file` warned "No Stata zip found" for all of them.
- **Idiosyncrasy.** Tanzania NPS (catalog 76 and siblings, #2097): the
  resources API answers HTTP 400 with a JSON `errors` field denying access;
  the archive's existence is unknown, not absent.
- **Done.** `_find_stata_zip_url` returns `(url, filename)` or a falsy
  `_StataLookupMiss(outcome, status)`: `empty` (200, no Stata zip listed),
  `denied` (401/403, or a 400 whose JSON `errors` states a denial), `http`
  (any other status, an unrecognised 400 included), `transport` (no HTTP
  answer), `malformed` (not the resources JSON).  `get_data_file` calls
  `_report_stata_lookup_miss`, which keeps the "No Stata zip found" message
  for `empty` (and for `None`, what existing test doubles return) and
  otherwise names catalog id, idno, the enumerated cause and the HTTP status,
  with no key, header, URL or body.  Every miss still returns `None` before
  any download or `_ACQUIRED_RELEASES` receipt, as before.
- Tests: `tests/test_gh2110_resource_lookup_outcomes.py` (the issue's mocks:
  denied 400 with `errors`, 401, 403, unrelated 400, 400 without JSON, 500,
  timeout, DNS, malformed JSON, non-dict, missing key, empty list, non-Stata
  list, a Stata resource; and through `get_data_file`, with and without
  `populate_cache`, that no download starts, no receipt and no `SOURCE.org`
  change).

## Merge-tree at the end (`git merge-tree --write-tree <branch> HEAD`)

Re-fetched 2026-12-20 after `7045ca0a7` (the PR #2199 unconflict); the tips
below are the ones read then.  Every origin lane branch is present, the cache
lane included.  The first fetch (after `d842f3b81`) had malawi-ethiopia's
`0d47d3c40` in conflict on `food_audit.py`; `7045ca0a7` removes it (below).

| branch | tip | result |
|---|---|---|
| `sweep/labor-gate-20261220` | `82231a046` | clean |
| `sweep/uganda-rulings-20261220` | `044fd8dfb` | clean |
| `sweep/ehcvm-a-20261220` | `b95f77bdb` | clean |
| `sweep/ehcvm-b-20261220` | `3ebae2b0e` | clean |
| `sweep/malawi-ethiopia-20261220` | `0d47d3c40` | clean (both orders) |
| `sweep/nigeria-niger-20261220` | `66c9e9ff3` | clean |
| `sweep/ethiopia-2192-20261220` | `8104131fa` | clean |
| `sweep/a5-sale-screen-20261220` | `e43ea2f1a` | clean |
| `sweep/cache-20261220` | `0a63c672b` | clean |

**The former conflict, `food_audit.py` with malawi-ethiopia (#2085), and
`7045ca0a7`.**  Both branches edited the `self.counts` line of
`_Support.__init__`: this branch added `"donor_prior_assignments"` to the
tuple, and that one adds the `areas` / `area_counts` lines after it.
`7045ca0a7` returns that line to base and opens the count at the end of
`prepare()` instead (`np.full(len(self.level), np.nan)`, still the last key,
still NA).  `attach` reads `self.status`, which only `prepare` sets, so the
key exists wherever it did; `observe_prior` is unchanged.  Checks:
`merge-tree` with `0d47d3c40` clean in both orders; a cherry-pick onto
`0cf0cb1c0` is clean (`merge-tree --merge-base=7045ca0a7^`; the result
differs from `0cf0cb1c0` only in `food_audit.py`, 4+/1-), and that candidate
(an unpublished `commit-tree`, `6bf4efde1`) is clean against `0d47d3c40` in
both orders.  Tests at `7045ca0a7` (`fw-2199b-7045ca0`): the #2084,
last-purchase, valuation-support, purchase-influence and #2038 files, 180
passed; M2084a-d killed, M2084e equivalent (as before), M2084f (the new
`prepare` statement replaced by `pass`) survives and is equivalent under the
one caller: `valuation_support` runs `median_price`, whose branch always calls
`observe_prior`, which assigns the key.  The merged tree (`7045ca0a7` +
`0d47d3c40`, auto-merged, `fw-2199m-7045ca0`): the same files plus their
`test_gh2085_current_area_support.py`, 194 passed.

**At `7a3bf9569` (after Q-2057 notes, Q-2104 (c) and the Q-2084 Site Q
half), re-fetched 2026-12-20:**

| branch | tip | result |
|---|---|---|
| `sweep/a5-sale-screen-20261220` | `e43ea2f1a` | clean |
| `sweep/cache-20261220` | `09ebe74ab` | clean |
| `sweep/calendar-20261220` | `2acbc5f4a` | clean |
| `sweep/ehcvm-a-20261220` | `b95f77bdb` | clean |
| `sweep/ehcvm-b-20261220` | `4dc7ebb85` | clean |
| `sweep/ethiopia-2192-20261220` | `8104131fa` | clean |
| `sweep/framework-g123-20261220` | `5569ab5b8` | conflict (expected, below) |
| `sweep/input-partial-20261220` | `40e8da54c` | clean |
| `sweep/labor-gate-20261220` | `602b24598` | clean |
| `sweep/malawi-ethiopia-20261220` | `0d47d3c40` | clean |
| `sweep/mwe-followup-20261220` | `7157ac5d0` | clean |
| `sweep/nigeria-niger-20261220` | `191d146ee` | clean |
| `sweep/uganda-rulings-20261220` | `044fd8dfb` | clean |
| `sweep/uganda-u15-20261220` | `deb3eb757` | clean |

`framework-g123` (#2213) holds `0cf0cb1c0` and cherry-picks of `7045ca0a7`
and `a44b3d64d`; this branch then edits the same Q-2084 lines again
(`af1997cd9`, `7a3bf9569`), so six files conflict: `transformations.py`,
`food_audit.py`, `tests/test_gh2084_prior_donor_report.py`,
`tests/test_purchase_gap_valuation.py`, AGENTS.md and Niger CONTENTS.org.
The simulated merge differs from `7a3bf9569` in those six files only, so
taking this branch's side there reproduces this branch's tree exactly,
provided `development` carries nothing else in those files by then (check
hunk by hunk at the real merge; whole-file `--ours` only if not).

### The #2213 round-1 review fixes, merged in (2026-12-21)

The review of `5569ab5b8` (REQUEST_CHANGES, documentation only; five
findings) is answered on a side branch, `sweep/framework-g13-fix-20261221`,
at `ddb4944b7` (parent `5569ab5b8`, so #2213's branch fast-forwards to it).
It describes #2213 as of `5569ab5b8`: the guide's Niger figures recounted by
the review (17,464 / 0 / 5,191 / 214; own_price's 64), the withholding,
`valuation_prior_donors` and `donor_prior_assignments` on the guide page;
the `cluster_features` failure sentence in the `food_expenditures`
doc_parts (data-methods.md regenerated), the guide, AGENTS.md and
`_valuation_geo`'s docstring; six rounds and 63.9% in the guide (#2162 item
A); the Site Q difference in `food_acquired_valued`'s docstring and the
guide; dated ledger notes.  Step `fw-g13fix-5569ab5`: hashes 0 of 559 /
2,345 / 45 / 38, the food_kg_factors positive control 75 / 503 / 0 / 3,
docgen `--check` passes, 130 tests passed.

Merged into this branch with a merge commit, no rebase.  Conflicts were
resolved in favour of this branch's later state: the five files only the
cherry-picks touched (`transformations.py`, `food_audit.py`, the two test
files, Niger CONTENTS.org) and this ledger are this branch's text exactly,
so the side branch's "a purchase Site Q flags still donates" sentences and
its ledger notes (true at `5569ab5b8`, not here) do not come across.
AGENTS.md is this branch's line with the side branch's `cluster_features`
sentence.  In the guide, the own_price and `valuation_support` paragraphs
describe the full donor rule, keep the review's figures attributed to
ruling Q-2084 (b), and add the Site Q half's Niger count (203 more
purchases withheld, no served value moved; `fw-q2084s-5f00a1c`); the
`cluster_features` and six-round fixes merged without conflict, as did
`country.py` and the regenerated data-methods.md.

### Re-scan 2026-12-21, after the #2084 CONTENTS entries (tips fetched then)

Every `sweep/*` branch dated 2026-12-19 to 12-21 on origin, against this
branch with the nine entries.  Two end-of-file conflicts were found first
and removed by placement (Cote d'Ivoire against `ehcvm-b`; Ethiopia, the
Q-2057 entry, against `ethiopia-kg`); the table is the result.

| branch | tip | result |
|---|---|---|
| `sweep/a5-sale-screen-20261220` | `e43ea2f1a` | clean |
| `sweep/cache-20261220` | `63ec2458c` | clean |
| `sweep/calendar-20261220` | `2b3774cba` | clean |
| `sweep/ehcvm-a-20261220` | `b95f77bdb` | clean |
| `sweep/ehcvm-a-followup-20261221` | `eb03a8504` | clean |
| `sweep/ehcvm-b-20261220` | `b1a72eac7` | clean |
| `sweep/ehcvm-b-main-20261221` | `028757d9f` | clean |
| `sweep/ethiopia-2192-20261220` | `8104131fa` | clean |
| `sweep/ethiopia-kg-20261221` | `816980149` | clean |
| `sweep/followups-pr-20261219` | `6024393cc` | clean |
| `sweep/framework-g123-20261220` | `5569ab5b8` | clean |
| `sweep/framework-g13-fix-20261221` | `ddb4944b7` | clean |
| `sweep/input-partial-20261220` | `11c04b1c8` | clean |
| `sweep/labor-gate-20261220` | `286a323c0` | clean |
| `sweep/malawi-ethiopia-20261220` | `0d47d3c40` | clean |
| `sweep/merge-queue-20261221` | `b2f476d09` | clean |
| `sweep/mwe-followup-20261220` | `c88401677` | clean |
| `sweep/nigeria-niger-20261220` | `ef887cb04` | clean |
| `sweep/tanzania-followups-20261219` | `f4e2af1f4` | clean |
| `sweep/trivial-20261221` | `b19d9b3f4` | clean |
| `sweep/uganda-rulings-20261220` | `341da754e` | clean |
| `sweep/uganda-u15-20261220` | `753004c2c` | clean |
| `sweep/followups-20261219`, `sweep/review-followups-20261219` | `9667ebb97`, `d1ee0edca` | conflict in AGENTS.md, the metrology docs, Uganda CONTENTS.org and `test_metrology_reader.py`, already against base `04325397a`; neither is in `development`; not this lane's |

### Stale text after Q-2084r, and the softened #2157 sentence (2026-12-21)

A sweep of the lane head for text the recipient rule makes false
(`1,694`; "every row is still priced"; "unconditional"):

- `docs/guide/country.md`: Malawi 2024-25's "201 of 1,694 cluster
  valuations" (GH #2085) is 1,693 at this head.  Measured on the lane
  alone (`fw-x2085l-19c0cfa`, warm root): 1,693 IHPS v-level valuations,
  889 households, MWK 2,826,735.48; the same tree with `lsms_library` at
  `ef6d7bbe4` reads 1,694 / 889 / 7,451,735.48.  The 201 is unchanged
  (the scratch merge with `mwe-followup`, `fw-q2084r-ef6d7be`).
- `ValuationLadderWarning`'s docstring, `_valuation_geo`'s docstring and
  its degraded-ladder warning said every row is still priced.  The
  national rung is still an unconditional fallback, but the donor and
  Site Q rules now leave some rows unvalued whatever the ladder; the text
  now says the missing rungs cost no row its price.  The two phrases
  `test_purchase_gap_valuation.py::TestCountryPathLadderWording` checks
  ("the national rung is an unconditional fallback", "purchase_gap_median
  has no unconditional fallback") are kept.
  `test_own_production_valuation.py::TestDegradedLadder` pinned the old
  full message and the old "still all priced" phrase; its two tests
  (five parametrised cases) failed on the reworded text
  (`fw-lanefix-19c0cfa`: 5 failed, 270 passed, 2 skipped) and are updated
  to the new wording, with the reason in the docstring.  Re-run on the
  final tree (`fw-lanefix2-d1f788e`, `d1f788e69` + this commit's code and
  tests): docgen check passes; 445 passed, 2 skipped over
  own_production_valuation, purchase_gap_valuation, gh2084,
  api_discoverability, pr_docs_lane, food_valuation_support and
  food_expenditure_coverage.
- Left alone: `transformations.py`'s EPAR comparison ("ours is an
  unconditional fallback, so no row is left unvalued") describes
  `median_price_valuation`'s national step, which Q-2084r does not touch
  (the withholding is in `food_acquired_valued`, its caller).  It was
  already loose before this lane: under `donor_keys` a row's national
  cell may hold no donor (GH #1698), and an item with no priced row at
  all is unvalued too.  Not reworded here; noted for the docs owner.

Advisor's note on `ddb4944b7`: "any failure of a script-built table
arrives as `CalledProcessError`" generalised from one measured case.
Side branch `9d9498f89` narrows it to "a failing script behind a
script-built table makes its `make` subprocess raise
`CalledProcessError`" (docstring, doc_parts, data-methods.md, AGENTS.md,
guide), checked on `fw-g13soft-ddb4944`: docgen check passes, hashes 0 of
559 / 2,345 / 45 / 38, 18 passed.  Merged into the lane as `d1f788e69`
(one AGENTS.md conflict, resolved to the lane's line with the softened
clause).  The stale-text commit on top: `fw-lanefix-19c0cfa` (19c0cfae0
+ the same code diff): docgen check passes, hashes 0 of 559 / 2,345 / 45
/ 38.

Follow-up commit on `e489fd4e5` (docs and docstrings only): the guide
and the AGENTS.md Q-2084r sentence state the `Feature()` limit above;
the two docstrings say rows the donor and Site Q rules "leave unvalued"
(the donor rule withholds purchases, not recipients).  `fw-docfix3-e489fd4`:
docgen check passes; hashes 0 of 559 / 2,345 / 45 / 38 against
`e489fd4e5`, with a positive control on the same step (a no-op in
`food_kg_factors`: 75 / 503 / 0 / 3, Ethiopia, GhanaLSS, Uganda).  Left
as dated: Malawi `CONTENTS.org`'s GH #2085 paragraph says "On v0.20.0,
1,694 of the 48,067 retained IHPS acquisitions used this price", which
is true of v0.20.0; today's Malawi entry gives the Q-2084r change.

Broad run at the lane head `e489fd4e5` (no diff, warm root
`fw-q2084r-ef6d7bb`; `fw-head-e489fd4`): docgen check passes; the val
list 770 passed, 2 skipped; the val2 list 966 passed, 0 failed (the Mali
and Tanzania pins that failed at `ef6d7bbe4` + the diff now pass, as
moved in `a0e19368a`).  `9b4cf5c24` after it changes docs and docstrings
only (0 hashes, above).

### #2213 unit-tests failure: the Mali #1045 test pinned rounded Age (2026-12-21)

CI on #2213 failed one test at `5569ab5b8` (run 50698923672) and at its
update merge `883264c14` (run 50831143880):
`test_gh1045_mali_ehcvm_roster_clock.py::test_own_mali_clock_uses_public_grammar_for_age`.
Its last loop pinned the PUBLIC roster as `np.round` of the DOB-derived
age, the pre-#2057 value (Mali declares `Age: int`, and
`_enforce_declared_dtypes` rounded it before the canonical Float64 cast).
Everything the #1045 test guards (the public interview_date grammar, the
file read, sentinel and unparsed dates, read counts, the date-parse
reports, the legacy stated age, Country = Feature) is unchanged, so the
expectation moved with a dated comment citing ruling Q-2057:
`ac1e8a881` on `sweep/framework-g13-fix-20261221`, merged into the lane
as `49945b104`; the coordinator pushed it to #2213 as `fe296216d`.

- CI's own selection, run the CI way on n0226 (`fw-ci-9d9498f`;
  `9d9498f89` + the fix): data-free (`LSMS_SKIP_AUTH=1`, no AWS
  variables, `LSMS_S3_CREDS` at a missing file, an empty
  `XDG_CONFIG_HOME`, a fresh private root; the conftest saw no
  credentials), `-n 14 --dist=loadfile --timeout=600
  --timeout-method=thread`: 20,328 passed, 6,445 skipped, 4 xfailed, 0
  failed (19m58s).  CI's 20,411 + 1 counted the update merge with GitHub
  `development`, which this tree lacks.
- Other pinned whole ages: every test that reads `Age`,
  `household_roster` or `household_characteristics` for the ten countries
  #2057 moves was read.  The data-free ones ran above.  The credentialed
  ones CI skips (`test_{benin,civ,togo,gnb}_2021_wave`,
  `test_gh1063_roster_order`, `test_gh1565_burkina_leavers`,
  `test_age_dtype_consistency`), with `test_gh2057_fractional_age` and the
  #1045 / #1288 age files, ran cold in a fresh private root
  (`fw-agedata-9d9498f`): 329 passed, 4 skipped (Armenia and Nepal: no
  microdata), 0 failed.  None pins a rounded served age.

### Ruling Q-2084r-F: the valuation records ride `Feature()` (2026-12-21)

Maintainer, 2026-12-21: add the carrier.  `feature._ATTRS_CARRIERS` gains
`valuation` (keys `transformations.VALUATION_CARRIED_ATTRS` =
`valuation_sources`, `valuation_withheld_candidates`,
`valuation_prior_donors`; `per_country=True`), whose attach,
`feature._attach_valuation`, writes each key through
`transformations.merge_valuation_attrs`: the union rule lives with the
module that writes the records (`food_acquired_valued`).  A key no kept
country carried stays absent.  A one-country `Feature` result is keyed
too, where it used to keep the flat record (the `labels_unmatched`
precedent): `test_food_expenditure_coverage.py`'s three Feature-endpoint
reads and `test_own_production_valuation.py`'s one-country test now read
the record under `Niger` / `Uganda`.  Not carried, unchanged:
`valuation`, `valuation_geo_levels`, `valuation_purchase_gaps` (not in
the ruling; R11's counts reach a pooled result through
`food_purchase_coverage`).  On the `period=` degrade the carried records
describe the whole unconverted read, like the kg-factor records
(`_convert_convertible_waves`' docstring).  Guide and AGENTS.md
corrected.

- Hashes (`fw-carrier2-49945b1`, `49945b104` + the diff): 0 of 559 /
  2,345 / 45 / 38; positive control in the same step (a no-op in
  `food_kg_factors`): 75 / 503 / 0 / 3 (Ethiopia, GhanaLSS, Uganda).
  docgen check passes.
- Tests: 870 passed, 2 skipped over feature_attrs_carriers,
  food_expenditure_coverage, own_production_valuation,
  purchase_gap_valuation, gh2084_prior_donor_report, population,
  recall_period, api_discoverability, build_transform_hash,
  gh1911/1906/1970 (Feature kwargs and audit harness) and derivations
  (fresh root).  The new tests: the registry pins; a disagreeing synthetic
  pair (Liberia with all three records, Benin without
  `valuation_prior_donors`), one country keyed, a country with no record,
  no `valuation=`; and on real data `Feature('food_expenditures')
  (['Guatemala', 'Tanzania'], basis='total', valuation='median_price')`
  carries all three records for both countries, each equal to that
  country's `Country` record, with non-zero Site Q counts (6 passed on the
  warm root, none skipped).
- Mutants, all killed by `TestValuationSurvivesAssembly`: MF1 drops the
  carrier entry; MF2 `per_country=False`; MF3 the first country's record
  wins; MF4 drops `valuation_prior_donors` from the keys; MF5 re-attaches
  only when two or more countries are kept.

### Q-2084r-F follow-up: one stale docstring, the currency of the carried amounts (2026-12-21)

- `food_expenditures_from_acquired`'s docstring still said a pooled
  `Feature` result has no `valuation_sources` and a one-country result
  keeps the flat record.  It now describes the carrier.  The wider reader
  sweep (`valuation_sources|valuation_withheld_candidates|valuation_prior_donors`
  over `tests`, `docs`, `scripts`, `bench` and `lsms_library`) found no
  other Feature-result reader.
- The carried `amount`s are each country's own, in its own currency, also
  under `numeraire=`: `conversion.convert` saves `df.attrs` and restores
  them unchanged (`conversion.py:285-298`), converting columns only.  The
  guide now says so.  Measured (`fw-num-d0670a7`, warm root): on the
  Guatemala + Tanzania pair, `numeraire='PPP-2017'` takes `Expenditure`'s
  sum from 904,482,358.07 to 4,215,438.35, and all three carried records
  are equal to the unconverted call's (Tanzania's withheld high-tail
  amount stays 162,862,654.79 TZS), as is `Country('Tanzania')` under the
  same `numeraire=`.
- Hashes for this follow-up (`fw-ci2-d0670a7`): 0 of 559 / 2,345 / 45 /
  38 (a docstring; `_build_registry._norm` drops docstrings).  docgen
  check passes.
- **`d0670a7b6` broke one CI test that the 13-file run did not include.**
  The full data-free CI selection on `d0670a7b6` plus this follow-up
  (`fw-ci2-d0670a7`) gave 1 failed, 20,387 passed, 6,449 skipped,
  4 xfailed.  The failure was
  `test_gh1136_roster_derived_attrs.py::test_two_waves_carry_what_the_roster_carries`.
  That test requires every key in `feature._CARRIED_ATTRS_KEYS` either to
  ride the roster-derived path or to be listed in its `NOT_CARRIED` with a
  reason.  The three valuation keys are now listed there: they are
  written by food `valuation=` only, and the roster has no valuation.
  The full selection again, on `d0670a7b6` plus this follow-up
  (`fw-ci3-d0670a7`, data-free, `-n 14 --dist=loadfile --timeout=600
  --timeout-method=thread`): 20,388 passed, 6,449 skipped, 4 xfailed,
  0 failed (21m23s).  Hashes 0 / 0 / 0 / 0 and the docgen check pass in
  the same step.

### Cross-lane: AGENTS.md conflicts with `sweep/trivial-20261221` (2026-12-21)

My earlier note that every 12-19 to 12-21 sweep branch merges clean with
this lane is no longer true.  `sweep/trivial-20261221` at `44856472d`
(#1454) conflicts in `AGENTS.md`.  Base `04325397a` merges clean with it,
so the cause is this lane's `d842f3b81` (#2089).  Both commits edit the
one-line GH #1042 paragraph ("An item-level 'no kg factor'"), in disjoint
sentences:

- trivial rewrites the `u.org` / `no_kg_factor.yml` "still stale"
  sentences;
- this lane rewrites the "Cost, measured" clause.

The two edits commute (checked: applying each to the other's line gives
the same text).  The both-sides file and the exact old/new spans are in
`sue-compute/out/fw-crosslane-20261221/` (`AGENTS.both-sides.md`, md5
`4c4ff9e0`; `spans.txt`).

**At the development merge**, "resolve in favour of this branch" on that
line would silently delete trivial's #1454 sentence if trivial is in
`development` by then.  The both-sides text is the right resolution for
that paragraph.

Two consequences of #2089 for the trivial lane:

- `GhanaLSS/_/no_kg_factor.yml` lines 10-11 still say "A .yml sibling of
  data_scheme.yml is NOT a build input, so editing this file moves no
  cache hash".  That is false once #2089 is in: the file's bytes, comments
  included, are in every GhanaLSS L2-country hash.  The trivial lane edits
  the adjacent lines 12-13, so a fix here would conflict with it.
  Proposed wording, for whichever lane the coordinator picks: "Since GH
  #2089 the file's bytes (comments included) are hashed into every
  L2-country hash of the country, because a script that builds from the
  Country food API (Uganda nutrition) bakes the declaration into its
  parquet; Wave._input_hash does not read it."
- The trivial lane's "0 hashes" for its edit to that file holds on its own
  base only.  With #2089 in, the same bytes move every GhanaLSS
  L2-country hash (not the L2-wave ones).  If trivial lands after a
  re-warm of this lane, GhanaLSS re-warms twice.

**Coordinator ruling, 2026-12-21.** #2227 (`sweep/trivial-20261221`) lands
first.  At this lane's development merge after that:

- keep both sides' sentences in the #1042 paragraph, using
  `fw-crosslane-20261221/AGENTS.both-sides.md`'s text (approved), and do
  not resolve "ours";
- fix `GhanaLSS/_/no_kg_factor.yml` lines 10-11 on THIS lane in the same
  merge, with the wording above.

The double GhanaLSS re-warm is accepted.

### PR #2213 round 3 (2026-12-21): development's #2222 test pinned rounded ages

Review `4502ebb9` (REQUEST_CHANGES): development gained PR #2222 (GH #2204),
whose `tests/test_gh2204_ethiopian_leap.py::test_w2_served_ages_that_pr_2222_moves`
pins 14 served Ethiopia 2013-14 ages as whole numbers.  With #2057 they are
served unrounded.  `unit-tests` skips the test (`requires_s3`);
`pr-data-validation` runs it.  No library change.

- GitHub `development` at `5b50bfdea` (#2200 / #2206 / #2226 / #2222 / ...)
  merged into the PR head `fe296216d`: `60c25cebb`, no conflict.
- Measured cold, Ethiopia `household_roster` and
  `household_characteristics`, all waves, three private roots:
  development `5b50bfdea` (rounded, with #2222), `60c25cebb` (unrounded,
  with #2222), and `60c25cebb` with `calendars.py` as before #2222
  (`a361a5d80^1`; #2222's only code change).
  - #2222 under #2057: 70 served ages move, all in 2013-14 (33 by exactly
    -0.01 years; 15 up and 55 down in all), the rounded age of exactly the
    14 pinned people moves, and 3 households' counts move: `03020501907018`
    (`M 09-13` -> `M 04-08`), `12030100107200` (`M 14-18` -> `M 09-13`), and
    `07120102802002` (`F 09-13` -> `F 04-08`: person
    `07120108880280200204`, 9.0 -> 8.88).
  - The 14 served values equal the review's table.
  - #2057's table, Ethiopia row against development with #2222: 570 Age
    changed (was 533), 42 cross a bracket (was 41, which the review did not
    list), 12 cross 4, 5 newly under 1, 39 households (was 38), 0 size, 0
    added.  Totals 566,163 / 34,262 / 26,310 (the table above is updated,
    with a dated note).
- Edits: the 14 pairs, now unrounded both sides (`before` measured on the
  pre-#2222 tree), with a dated note that keeps #2222's rounded pairs; the
  docstrings of three tests; a third-household assertion (`F 04-08`,
  `F 09-13`, `F 14-18` = `[2, 1, 0]`); a dated paragraph after
  `Ethiopia/_/CONTENTS.org`'s leap-year section.
- Other tests that pin whole ages: development's new tests since `a361a5d80`
  were read; the one that reads `Age` is `test_gh2068_uganda_age_99.py`,
  whose Uganda ages are whole years at the wave stage (#2057's census:
  Uganda moves nothing).  The Ethiopia tests that compare exact ages
  (`test_gh1045_ethiopia_roster_nonfinite.py`,
  `test_gh1288_ethiopia_nested_age_source.py`) use invented data.  Both ran
  in the credentialed run below.
- Checks (`fw-r3ci-60c25ce`, `fw-r3age-60c25ce`, `60c25cebb` + the diff,
  byte-identical to the commit apart from this section):
  - hashes `60c25cebb` -> fix: 0 of 559 / 2,345 / 45 / 38 (tests,
    `CONTENTS.org` and the ledger; no positive control in this step, the
    probe is the one whose control moved 75 / 503 / 0 / 3 in
    `fw-carrier2-49945b1`);
  - docgen check passes before and after;
  - the CI `unit-tests` selection, data-free, `-n 14 --dist=loadfile
    --timeout=600 --timeout-method=thread`: 20,967 passed, 6,526 skipped,
    4 xfailed, 0 failed;
  - credentialed, cold, fresh private root: 508 passed, 5 skipped (Armenia
    and Nepal, no microdata; `convertdate` not installed), 0 failed, over
    `test_gh2204_ethiopian_leap`, `test_ethiopian_calendar`,
    `test_gh2068_uganda_age_99`, `test_gh1045_ethiopia_roster_nonfinite`
    and the 13 age files of `fw-agedata-9d9498f`.
- Round-2 notes 1-3 of the review (a commit SHA at line 592, "fails" ->
  "is unavailable" in `_valuation_geo`'s docstring and two other places,
  "Only where" in `data-methods.md`) are not addressed here: not blocking,
  and not in this round's brief.

### Refresh of 2026-12-24: development `d302d4a1f` merged (`16bbf8c9e`)

Branch `sweep/framework-refresh-20261224`; merge base `ac1e8a881d`, 1,496
commits of development.  Nine conflicts, both sides kept in each.  AGENTS.md:
the purchase-gap paragraph (this branch's Site Q donor text, development's
note that GH #2156 has since fixed Ethiopia's bare District codes) and the
GH #1042 paragraph (the text approved on 2026-12-21).  `feature.py`: the
`valuation` carrier is last in `_ATTRS_CARRIERS`.

*Hash probe* (`fr-hash`, `d302d4a1f` against the merge): 585 of 585 country
tables, 2,445 of 2,475 wave tables (30 `None` on both sides), 53 of 53
`build_transforms_fingerprint`, 21 of 38 `framework_imports_fingerprint`.

*Tables that did not exist when this branch was written.*  Cold and warm, both
arms in private roots on one node (`fr-newb` / `fr-newh`, scripts
`scripts-prt/newt.py`, `newc.py`): 44 tables of
14 countries (every table added since the merge base, 26, and 18 that gained
columns or share their scripts), values, index, dtypes, `attrs` and warnings.
One differs: Senegal `plot_inputs` returns its seven `*_unlisted` flags as
`boolean` on a warm read, where development returns the text `'False'`
(9,368 rows each).
An instrumented writer in the base arm (`census2012_patch.py`) found no new
table that hands `to_parquet` an all-bool or all-number object column.  Two
tables that already existed do: Cote d'Ivoire `shocks` (five `Affected*`
columns per wave, whose `Country` result is equal: the canonical bool cast
already undid the text) and Senegal `plot_inputs` (the seven flags above).
`v` in the `sample` of Burkina Faso, Cote d'Ivoire and Niger mixes strings and
integers and stays text under either writer.

*GH #2030, reach grown.*  Curated `missing_codes.yml` files went from 3
countries to 20, and `get_dataframe(columns=)` refuses a listed file unless
every curated variable is among the columns.  No caller in the library passes
`columns=`.  Reading those variables internally and dropping them after the
decode is a choice for the reviewer (PR text).

*GH #2104 beside `_relabel_sum`.*  Development's crop relabel sum keeps a
non-additive value on which the merged rows agree; ruling Q-2104 (c) blanks a
summed food row's `Price` even where the quotes agree.  No code is shared.

*Tests at the merge:* both halves without `requires_s3` (`fr-h0`, `fr-h1`,
at `16bbf8c9e`, n0022, load 60-95): 12,296 + 11,181 passed, 15 + 28 skipped, 4
xfailed, 7 failed.  One was a silent merge error, fixed: git merged
`_ATTRS_CARRIERS[12].attach is F._attach_valuation` without a conflict although
the entry is now 18.  Six are 75 s child timeouts (Malawi 2010 and 2019-20
`plot_labor`, Malawi 2016-17, Mali 2018-19 and 2021-22 `plot_features`, Niger
`plot_inputs`); run again beside `d302d4a1f` on one node (`fr-ub` / `fr-uh`),
Malawi 2016-17 and Mali 2018-19 time out in both arms at the same durations and
the other four pass in both.  `gen_data_method_docs.py --check` and the shard
file are clean.  97 `requires_s3` tests of 21 food, valuation and writer files
(`fr-s3`, cold private root): 96 passed; the GH #2085 Malawi pin moved to the
predicted 1,693 rows / MWK 2,826,735.48 and is updated.  130 more of 19 files
(`fr-car`, at `6f4b7870c`): 96 passed, 34 skipped (no warm Nigeria
`crop_production`).  Other `requires_s3`
tests, and the mutants, have not been run again at the merge.

*AGENTS.md: development sentences this branch replaces.*  Three, each by a
ruling: "a purchase Site Q flags, below, still donates to them" with its "Only
Niger 2018-19 ... 19 other ... frame-equal" (Q-2084, Q-2084r); a summed row's
`Price` "is re-derived from those sums" (Q-2104 (c)); "the `.yml` is not a
build input" now reads "was", with the GH #2089 clause (coordinator,
2026-12-21).

*Read, no change needed.*  `_purchase_counts` applies `valuation_withheld` to
purchased rows only, so withheld recipients do not enter it.  Site Q's cells
for `food_acquired` are as they were.  `roster_to_characteristics` casts
`ResidenceMissingCode` through `boolean`, so either stored type works.
`crop_valuation` writes no `attrs` key that the `valuation` carrier names.
`tests/test_feature_attrs_carriers.py` pins carriers by position, so the next
carrier added on development will move `[18]` again without a conflict.

*Numbers to rewrite after the measurement:* the Q-2084 / Q-2084r entries in the
countries' `CONTENTS.org` (Ethiopia's predate GH #2156), AGENTS.md's
purchase-gap and GH #871 paragraphs, the guide's Niger "203 more purchases",
and the close comments drafted below.

*To measure again, development against the merged branch, both arms cold in
private roots on ONE node (warnings are comparable only so).*

| step | what | countries | cost per arm |
|---|---|---|---|
| A | every table through `Country`, cold then warm: values, dtypes, `attrs`, warnings; the writer census in the base arm (`fw_all.sh`, `newc.py`) | all 38 | 3 to 9 table-hours cold (2.2 on a quiet node and 6.6 on a busy one in the 12-20 sweeps, for 456 tables; 585 hashes now), 0.5 warm; with 6 processes about 1 to 2 h |
| B | `food_expenditures(basis='total')` with `median_price`, `own_price`, both, and `purchase_gap_median`; `attrs` counts (`census2084b.py`, `census2084r.py`, on A's warm roots) | every country with `food_acquired`; old movers: Tanzania, Guatemala, Ethiopia, Malawi, Panama, Nigeria, Mali, GhanaSPS, Niger, Cote d'Ivoire, GhanaLSS, Uganda | about 1 h |
| C | `Feature('food_acquired')` and the four `food_prices` modes (`census2104c.py`) | the 12-20 list (GhanaLSS, Guatemala, Panama, Serbia, Uganda); who serves `Price` today was only grepped, so take the list from step A's frames | about 20 min |
| D | `Wave` API dtypes of the columns the census names; Uganda `nutrition` after an edit to `no_kg_factor.yml` | census hits; Uganda | about 15 min |
| E | every `requires_s3` test, and the mutants of each item | - | not timed; the 21 files took 57 min at `-n 4` |

A to D: about 3 to 4 h with both arms side by side at 12 processors on a
quiet node, and up to twice that on one as busy as n0022 and n0128 were on
12-24 (load 60-95: 44 tables cost 1.25 and 1.44 table-hours, and one step did
not start in 20 minutes).  No arm can beat its slowest country (17 to 44
minutes, Malawi and GhanaLSS).  Use n0022 (415 GB free); the 44 tables took
1.4 GB per arm with their source files, so allow 20 GB for both arms.  Donor and
recipient rules (rulings Q-2084 and Q-2084r) cannot be told apart by two arms;
a third arm with the recipient rule reverted repeats B only, about 1 h more.
#2057 needs nothing: its code is on development in both arms.
Riders of the same rebuild go in before A: issue 2142 (`plot_labor` keys), part
3 of issue 1748 if the maintainer says yes, and the open follow-up that
`Country(...)[wave]` names the food item level `i`, not `j`.

**Every served count above this entry was measured on 2026-12-20 / 21, before
this merge, and none is current** until the corpus comparison is run again.

## Slips (for the coordinator)

- **Closing keywords in two published commit messages**, against the "(issue
  N)" rule: `67d1018da` ("PR body resolves #2084") and `21c7c7172`
  ("(Resolves #2104, Resolves #2084 (the Site Q half))").  Both quote the
  draft PR body.  GitHub reads them when the commits reach `development`,
  so merging the group-4 PR closes #2084 and #2104 by the commits as well
  as by the PR body; the group-4 PR is meant to resolve both, so the
  effect matches, but it is not under the PR's control.  Not amended
  (published).  Every later message was checked for the pattern.

## Drafts for GitHub (not posted; GitHub is read-only for this lane)

### Close #2084 (on merge of #2213; the last paragraph once the group-4 PR merges)

> The report: `food_acquired_valued(...).attrs['valuation_prior_donors']`
> (carried by `food_expenditures`) and
> `valuation_support(...).rows.donor_prior_assignments`, with
> `provenance: 'unknown'` where a frame has no `Derivation`; the docstrings
> now say that `reported` means the input already carried an amount, which
> may itself be an estimate.  By maintainer ruling (Q-2084 (b), 2026-12-20)
> the withholding is the default rather than an opt-in: `median_price` and
> `own_price` withhold as donors every purchase the purchase-gap rung
> withholds for its `Derivation` key (estimated from other households, a
> suspect lot, a withheld value).
>
> In the original #2213 comparison, the derivation rule alone affected
> Niger in 2018–19. With `median_price`, 1,220 nonpurchases changed
> price and four lost their valuation, a decrease of XOF 174,813.19.
> With `own_price`, 64 lost their valuation, a decrease of XOF 243,425.
> Purchase amounts, the #1708 rule and the defaults of
> `food_expenditures` without `valuation=` stayed unchanged. The
> repeated estimate that lets a small cell reach its threshold is
> cluster B in `tests/test_gh2084_prior_donor_report.py`. The census
> here measures how many valuations the derivation rule removed.
> The donor report counts excluded purchases.
>
> Q-2084 and Q-2084r extend the same quantity check to price sources
> and recipients. The updated comparison from 2026-12-25 covers 20
> food surveys. Excluding 1,562 more purchases changes 2,777 median
> valuations and removes 13 own-price valuations. Screening the
> recipients leaves 463 nonpurchases unpriced, of which 452 otherwise
> had a median and 32 an own price. The two changes overlap on 13
> median valuations. The net change affects 3,216 median prices.
> The existing purchase-gap results stay the same.
>
> Check `valuation_prior_donors`, `valuation_sources` and
> `valuation_withheld_candidates` for counts and amounts. The
> `Feature` result now keys all three reports by country. The country
> notes record the differences by round.

### Close #2104 (on merge of the group-4 PR)

> Under ruling Q-2104 (c), `Country._normalize_dataframe_index` and
> `feature._collapse_duplicate_index` preserve each single report's
> quote or blank. Rows summing multiple reports have no single price.
> In GhanaLSS, dropping `visit` produces 1,106,800 sums and 631,105
> single reports. Of the sums, 1,077,996 lose a calculated unit value.
> Of the single reports, 591,012 lose a calculated value, 40 return
> to the recorded price and 888 regain a quote. The number of nonmissing
> prices goes from 1,708,137 to 40,017. Of the changed entries, 1,139,087
> previously held a 1.0 on monetary rows. Country data, the pooled data
> for Guatemala, Panama, Serbia and Uganda, and all four `food_prices`
> modes in the five surveys are unchanged. The grain audit treats
> `Price` as reconciled.

### Close #2136 (resolved at base)

> Resolved by #2171 (merged; `c2d00eac1`, with `aa6151ea0` and `6c846a6cc`).
> Each connected component now counts the admitted reports in a stated size
> of the standard unit, served as `price_anchor_n` on prices and
> `factor_anchor_n` on conversions, beside the existing `*_places` /
> `*_periods` reach.  Mass and volume are separate fits, since the standard
> unit is part of the block.  `tests/test_capeau_dercon.py` (lines 274-353)
> reproduces the three synthetic fits here: the first two differ in
> `factor_anchor_n` (12 against 1), dropping the single kg report leaves the
> native sachet price estimated with the comparison `unanchored` and a count
> of 0, held-out metric reports leave the count, and price and package
> components are counted separately.  Documented in
> `docs/guide/metrology.md` (Uncertainty and validation) and
> `docs/api/metrology.md`.  No cache key moves (Metrology is read-side).

### Close #1971 (verified at base `04325397a`)

> Fixed by remedy 1, as ruled in #1957 Q4 (a), and released in v0.20.0.
> - Commit `eb002f949`, merged in #1980 (`f53fee238`), adds
>   `null_read_audit._is_output_parquet` (`lsms_library/null_read_audit.py:198`);
>   `audit_read` returns early (`:255`) for a parquet in the library's output
>   layouts under `data_root()`: `{C}/var/`, `{C}/_/`, `{C}/{wave}/_/`, and
>   the private Make roots.  Both instances here fall in those layouts: Niger
>   `var/crop_production.parquet` and Malawi `2024-25/_/plot_features.parquet`.
> - Raw sources and external parquets are still audited
>   (`tests/test_null_read_guard.py::test_library_parquets_use_the_declared_column_check`,
>   `::test_raw_sources_still_get_the_parse_check`), and Site B still checks
>   required declared columns on every serve.
> - No cache key moved (`null_read_audit` callables are in `_EXCLUDED_CALLABLES`).
>
> Not done: re-running the corpus null-read census this issue asked for.

### Close #2114 (verified at base)

> Fixed on development by `0007a569f`, merged in #2127 (`4cc9d1a8c`).
> `Tanzania/2008-15/Documentation/LICENSE.org` line 3 now points to catalog
> 3814 (the Uniform Panel Dataset), and `SOURCE.org` links the original-round
> holdings under `Data/NPS-R1` to `NPS-R4` to their own entries (76, 1050,
> 2252, 2862; lines 36-41).  Documentation only; nothing served moves.

### Close #1983 (after #2155, merged in base)

> The acceptance criteria are met or handed on:
> 1. Inventory (criterion 1): #2109 (`c7ea2da23`), regenerated under #2155;
>    `scripts/generate_missing_codes.py`.
> 2. Codes and suspicious patterns with evidence (criterion 2): tier A
>    (generated, `countries/{C}/_/missing_codes_tier_a.yml`), tier B
>    decisions for Burkina Faso, Mali and Niger with evidence, tier C reported
>    (`SuspectCodeWarning`).  Remaining unlabelled code-shaped values and
>    ages 97-99: #2161.
> 3. Rules applied at the source before aggregation (criterion 3):
>    `get_dataframe` decodes per file, variable and code; native access via
>    `missing_codes=False`; `ResidenceMissingCode` keeps a refusal distinct
>    from a skip.  Remaining: Tanzania's tier-A table after #2127 (#2158),
>    ruling 3's 14 `Manquant` mappings (#2159), ruling 5's acquisition scan
>    (#2160), and the four queued migrations below (new issue).
> 4. Mali regression tests (criterion 4) and 5. published coverage
>    (criterion 5): #2020, #2109, #2155 (`docs/guide/missing-codes.md`,
>    `missing_code_reports()`, the stamped `lsms_missing_code_audit`).

### New issue (residual of #1983 §9.3): four queued missing-code migrations

> Title: Move the four remaining local missing-code fixes into `missing_codes.yml`
>
> #2155 moved five local masks into the per-country decision files
> (`.coder/ledger/1983-missing-codes.md` §9.3).  Four were queued, each with
> a reason:
> - `niger.py` community prices (#1088): the code is mixed with a `qty > 0`
>   rule in one mask; split the code from the rule.
> - Niger 2011-12 `crop_production.py` (#865): codes inside a unit
>   reconciliation.
> - Mali `people_last7days.py` hours: a range rule, not a code; decide
>   whether it is a decision-file rule at all.
> - CotedIvoire `stata_missing_map`: Stata format tags, already NaN at the
>   read; record them in the report rather than move a rule.
> Each needs a measurement of the served change, and a decision-file edit is
> a cache event for that country (both files are hashed into
> `Wave._input_hash`).

### New issue (residual of #1966, items 2 and 3)

> Title: Name a make child's original exception when a wave script fails
>
> From #1966 (item 1, the fresh-memo fixture, is done on
> `sweep/framework-20261220`):
> - Item 3: when a wave script raises inside `make`, the parent raises
>   `CalledProcessError` (correctly not read as absence), but the original
>   exception's class and message stay in make's stderr, and a `Feature()`
>   warning names only `CalledProcessError`.  Attach the child's last stderr
>   lines, or the original exception's class and message, to the error as a
>   note.  #1957 item 3 (Tanzania shocks) is one instance.
> - Item 2 (watch only): `test_gh1288_zero_exit_freshness[Alpha]` once aborted
>   in its make child with a core dump on a node at load 44 with swap full.
>   If it recurs, record the node's load and memory.

### New issue (residual of #2092): lazy `cfe` import

> Title: `import lsms_library` spends 2 s importing `cfe` for one helper
>
> Profiled on `sweep/framework-20261220` (step `fw-2092prof-1e732b6`):
> `transformations.py:13 from cfe.df_utils import use_indices` is 2.05 s of
> the 3.25 s `import lsms_library`, paid by every subprocess (a Uganda
> `income` Make test runs 20 Python processes).  `Uganda/_/uganda.py`,
> `Ethiopia/_/ethiopia.py` and `Uganda/_/regions_are_markets.py` import it
> too.  Importing it inside the functions that call it would cut child
> start-up by about 2 s.  Cost: `transformations.py` is folded into
> `framework_imports_fingerprint` for Ethiopia, GhanaLSS and Uganda, and the
> country modules are build inputs, so measure the hashes; a re-warm of
> those countries is likely.

### New issue (residual of #2128): carry the off-label record to `harvest_kg` and Metrology; the raw Q6d

> Title: Surface the served-factor label check beyond `harvest_kg_factors`
>
> `sweep/framework-20261220` (#2128) adds `kg_label`, `kg_label_ratio` and
> `kg_used_off_label` to `harvest_kg_factors`' frame and
> `attrs['kg_used_off_label']` (198 of 332,496 judged rows off the label,
> all on the `reported` layer: Uganda 161, Burkina Faso 37).  Not done:
> - `harvest_kg` does not carry the factor frame's attrs onto its output,
>   so a caller of `harvest_kg` (or `crop_production(..., kg)` paths) does
>   not see the record;
> - Metrology's held-out sale-price checks do not surface it, which is the
>   case the issue opened with;
> - the issue's second count (raw Q6d, 232 of 28,728 pairs): since the
>   Uganda lane's U8 ruling (G5) 2009-10's Q6d is `KgFactor_raw`, which no
>   kg rung reads, so judging it against the label needs its own diagnostic
>   or a ruling.
> Read path only; expect 0 hashes.  Recommendation: narrow #2128 to these
> three points rather than open a new issue.

### New issue (residual of #2032): a fitting caller reads the pairing record

> Title: Metrology fits refuse or flag a frame whose common-grain sum paired rows
>
> `sweep/framework-20261220` (#2032) records, on a `Feature` common-grain
> frame, which keys summed a quantity-only row with an amount-only row
> (`attrs['common_grain_pairing']`: Burkina Faso 27 disjoint pairs and 170
> partial of 161,266 summed groups in 2014; GhanaLSS 0 and 3; Niger 0 and
> 4).  No fitting caller reads it: `Metrology.capeau_dercon` on such a frame
> still fits the manufactured pairs.  Remaining from the issue's suggested
> resolution: a guard (warn or refuse) in the fitting callers on a frame
> carrying the record, and the issue's fit-level tests (fitted price and
> memberships for disjoint partial pairs, a full pair plus a value-only
> visit, fully paired repeats, a single-visit control and the safe native
> path).  Read path only.  Recommendation: narrow #2032 to this.

### Residual of #2038: period and currency metadata

> The identity and blank-place clauses are done on `sweep/framework-20261220`.
> The clause "check that inconsistent period or currency metadata cannot
> silently ..." is not: `t` is served as text corpus-wide and the currency
> check is #1998's diagnostic, so no code change was made here.
> Recommendation: narrow #2038 to that clause, or close it pointing at #1998
> if the maintainer agrees #1998 covers it.

### Residual of #2145: watch only

> The wrapper now publishes the failing checked-in test's line and exception
> class (`junit <outcome> <file>::<function> line=N exception=Name`).  The
> credentialed replay (option 1) was not attempted.  Recommendation: keep
> #2145 open as a watch until the next recurrence names the assertion, then
> close or retitle; no new issue.

### Residual of #2083: a number beside an undecoded label

> `to_parquet` now keeps an object column of numbers numeric (floats
> `float64`, integers `Int64`), so Mali's EHCVM GPS reads back as numbers at
> the Wave API cold and warm (the released inputs, after the #1983 decode).
> By design it does NOT cast a column holding text beside numbers: the
> issue's synthetic reproducer patches the reader so the label `"missing"`
> is never decoded, and that column still reads back as text.  A label the
> decode does not know is a missing-code question (#1983 successors), not a
> writer question.  Checked here: the Mali Country `cluster_features`
> frames are unchanged cold and warm (the issue's 544 of 551 and 511 of 513
> pairs), and reading a root built before the change rebuilds and serves
> what a fresh root serves.  Not checked here: the issue's "verify both
> axes against the released source" row by row, and that no numeric
> sentinel reaches a derived location (the writer adds none: it only
> changes the type of values already there).  Recommendation: close #2083
> as handled by the writer plus the #1983 decode, with the EHCVM-A hook
> (`e413b640a`) as belt and braces, or narrow it to the source
> verification if the maintainer wants that recorded.

### Residual of #2030: migrate Malawi's readers

> `get_dataframe(fn, columns=[...])` reads chosen Stata columns through
> every read policy, and equals `malawi.read_module_d_columns` on the real
> `ag_mod_d.dta`.  `Malawi/_/malawi.py` still calls its own pyreadstat
> helper (the brief kept it unchanged).  Moving it to `get_dataframe(...,
> columns=)` is a Malawi re-warm (the country module is a build input of
> every Malawi table).  Note: the helper skips a requested column the file
> lacks (the 2016-17 cross-sectional `ag_mod_d.dta` lacks one of the
> plot_labor list), while `get_dataframe(columns=)` raises `KeyError`
> naming it, so a migration must ask for the file's columns or the
> reader needs an explicit skip option.  Recommendation: narrow #2030 to
> that migration.

### Residual of #2089: over-invalidation

> The country hash now includes `no_kg_factor.yml` where it exists
> (GhanaLSS, Niger, Uganda).  Only Uganda `nutrition` reads the declaration
> at build time, but every table of the three countries re-warms on an edit
> to the file (75 of 559 table hashes).  Scoping it to the tables whose
> build reads the food API needs per-table hash scoping, which
> `Wave._input_hash` does not have.  Recommendation: narrow #2089 to the
> scoping, or close it and fold the scoping into a per-table-hash issue.

### Draft PR body, group 4 (opens once #2213 merges; fill the bracketed lines after the merge of development)

Title: Framework sweep, group 4 (re-warm): writer dtypes, `columns=`, the
`no_kg_factor` hash, summed-row Price, Site Q donors

> Framework sweep, 2026-12-20, group 4 (`sweep/framework-20261220`).
> Groups 1-3 merged as #2213 (with its round-1 review fixes,
> `sweep/framework-g13-fix-20261221`, merged into this branch at
> `1a3acc70e` and, with its narrowed script-failure sentence, at
> `d1f788e69`); GitHub `development` is merged into this
> branch at [merge SHA], conflicts resolved to this branch's text (the
> Q-2084 lines in `transformations.py`, `food_audit.py`,
> `tests/test_gh2084_prior_donor_report.py`, AGENTS.md and Niger's
> CONTENTS.org, where #2213 carries ruling (b) and this branch the full
> donor rule).  One exception, by coordinator ruling (2026-12-21): AGENTS.md's
> GH #1042 paragraph keeps both sides' sentences (#2227's #1454 sentence
> and this branch's #2089 "Cost, measured" clause; the approved text is
> `fw-crosslane-20261221/AGENTS.both-sides.md`), and
> `GhanaLSS/_/no_kg_factor.yml` lines 10-11, which #2089 makes false ("NOT
> a build input"), are corrected in the same merge.  Every cache hash moves (`_normalize_dataframe_index`, the
> writer, `get_dataframe`): one corpus-wide cold re-warm, the one #2155
> already needs.
>
> - Resolves #2012 (the writer stores an all-bool object column as
>   boolean; ruling Q-2012 keeps it here; #2031's per-column typing
>   question stays open)
> - Addresses #2083 (an object column of numbers stays numeric; Mali's GPS
>   reads back numeric cold, warm and across the cache transition; the
>   row-by-row source verification is not done, narrow or close)
> - Addresses #2030 (`get_dataframe(columns=)`; migrating Malawi's readers
>   is a Malawi re-warm, narrow)
> - Addresses #2089 (`no_kg_factor.yml` is hashed; scoping it to the tables
>   that read it needs per-table hashing, narrow)
> - Resolves #2104 (ruling Q-2104 (c): a summed row's `Price` is blank;
>   every other row keeps its recorded `Price` or blank; #2213 carried the
>   schema note)
> - Resolves #2084 (the Site Q half: ruling Q-2084, the full donor rule;
>   `median_price` and `own_price` withhold purchases Site Q flags, both
>   tails, as R11 does; and ruling Q-2084r: they leave a produced or gifted
>   row unvalued when Site Q flags its own quantity, counted per tail as R11
>   counts gaps; read path, 0 hashes; dated CONTENTS.org entries in the nine
>   countries either moves)
> - #2057: a dated CONTENTS.org entry in each of the ten countries whose
>   served `Age` moved (ruling Q-2057; no code)
>
> Served changes, measured in private roots:
> - #2104: at the Country route no collapse runs in any of the five
>   countries that serve `food_acquired.Price`, so `food_acquired` and all
>   four `food_prices` modes are frame-equal.  At `Feature`, Guatemala,
>   Panama, Serbia and Uganda are frame-equal; GhanaLSS (assembly drops
>   `visit`) blanks 1,052,683 summed rows' unit values and returns its
>   624,795 unsummed rows to their recorded `Price` (584,702 become blank,
>   928 take a recorded quote); non-null `Price` 1,676,514 -> 40,017, 1,107,464 of the blanked
>   values the fabricated 1.0 on `u='Value'`.
> - #2084 (Site Q half): 1,563 purchases withheld in 14 countries;
>   `median_price` reprices 2,821 rows in eight (Tanzania 798, Guatemala
>   627, Ethiopia 513, Malawi 421, Panama 264, Nigeria 149, Mali 43,
>   GhanaSPS 6), `own_price` leaves 13 unvalued; Niger does not move.
>   Cost: the Site Q flags now run on every `median_price` / `own_price`
>   call (GhanaLSS, 5.3M rows: `median_price` about 31 -> 43 s per call,
>   `own_price` about 17 -> 27 s; Malawi 10 -> 12 s and 5 -> 6.6 s).
> - #2084 (recipients, Q-2084r): 463 rows withheld in 11 countries;
>   `median_price` leaves 452 unvalued that it had priced, in nine (Tanzania
>   82, TZS -162.9 million of 1,063.3 million; Malawi 64, MWK -32.4 million;
>   Mali 24, XOF -29.6 million; Niger 8, XOF -4.9 million; Nigeria 179,
>   NGN -2.0 million; Ethiopia 32, ETB -0.9 million; Guatemala 42; Panama
>   20; Cote d'Ivoire 1), `own_price` 32 in six; GhanaLSS and Uganda
>   withhold one unpriceable row each.  Pins moved with the reason: Mali
>   #1983's 2014-15 Feature total (108,528 -> 108,506 rows, XOF
>   253,256,251.59 -> 223,627,807.30) and Tanzania #1993's exposure table
>   (forward rows 21 -> 8; no Site Q-high forward row is priced).
>   The degraded-ladder `ValuationLadderWarning` no longer promises that
>   every row is priced; it says the missing rungs cost no row its price
>   (two wording tests updated).  Ruling Q-2084r-F: a `Feature` result
>   now carries `valuation_sources`, `valuation_withheld_candidates` and
>   `valuation_prior_donors` keyed by country for every kept country (a
>   new `_ATTRS_CARRIERS` entry, merge rule in `transformations`; read
>   path, 0 hashes); before, a pooled call kept the counts only for the
>   reviewed countries, through `food_expenditure_coverage`.  A
>   one-country `Feature` result is keyed too, where it used to carry the
>   flat record (the `labels_unmatched` precedent).  The carried amounts
>   stay in each country's currency, also under `numeraire=`.
> - #2012 / #2083: dtypes only (the Wave API's bool and number columns; at
>   the Country API Senegal `plot_inputs`' `*_unlisted` flags and Mali
>   `household_roster.MonthsSpent`); values and nulls equal.
> - #2089: Uganda `nutrition` rebuilds when the declaration changes.
>
> [Tests at the merge: N passed.]  Earlier at `7a3bf9569`: 1,365 passed,
> 19 skipped, 0 failed over 29 files beyond the per-item runs (ledger),
> and the remaining food-valuation files, where one pin moved as measured
> (Mali 2014-15's `median_price` total, XOF +961.43, `9607a78bb`).
> **Cross-lane:** `mwe-followup`'s #2085 test pins Malawi 2024-25's
> v-level valuations (1,694 rows, MWK 7,450,487.98); with this branch they
> read 1,693 rows and MWK 2,826,735.48 (also on this branch alone,
> `fw-x2085l-19c0cfa`; the guide's "201 of 1,694" now reads 1,693) (the
> full donor rule +1,247.50, by
> revert; the recipient rule withholds one v-level valuation, -4,625,000;
> households, District and Region unchanged), so the second of the two PRs
> to merge moves them; mutants for every item killed except the
> equivalent M2084f.  Hash probes, censuses and §6 rulings:
> `.coder/ledger/sweep-framework-20261220.md`.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)

### Draft PR body, groups 1-3 (as drafted; the coordinator opened #2213 from it)

> Framework sweep, 2026-12-20 (`sweep/framework-20261220`, base `04325397a`).
>
> **Split for release.** Groups 1-3 (`0cf0cb1c0`, then the food_audit
> unconflict `7045ca0a7` and the Q-2084 (b) ruling `a44b3d64d`, both of which
> cherry-pick cleanly onto it) move no cache hash.  Group 4 (the commits after it: #2012, #2083, #2030, #2089) moves
> every hash and rides #2155's corpus-wide re-warm; it can be its own PR.
>
> Group 1 (tests, docs, audit harness; 0 hashes)
> - Resolves #2162
> - Resolves #2150
> - Addresses #1966 (item 1; items 2 and 3: new issue drafted in the ledger, split)
> - Addresses #2092 (child deadlines and profile; the lazy `cfe` import: new issue drafted, split)
> - Resolves #1970
> - Resolves #2039
> - Addresses #2145 (the line and class are published; keep open as a watch until the next recurrence, no new issue)
> - Addresses #2104 (schema note; the additive Price recompute is ledger Q-2104, new issue drafted, split)
>
> Group 2 (read path; 0 hashes)
> - Resolves #2157
> - Addresses #2038 (identities and blank places; the period and currency clause remains, narrow)
> - Resolves #2057 (served Age fractions: ledger Q-2057)
> - Resolves #2110
> - Resolves #2024
> - #2136: resolved at base by #2171; close comment drafted, no commit
>
> Group 3 (diagnostics, and one ruled read-path change; 0 hashes)
> - Addresses #2128 (the served-factor label check; `harvest_kg` and Metrology surfacing and the raw Q6d remain, narrow)
> - Resolves #2084 (the report, and by ruling Q-2084 (b) the non-purchase rungs withhold the estimated donors: Niger 2018-19 `median_price` 1,224 rows, `own_price` 64; no other country moves)
> - Addresses #2032 (the pairing record; a guard in the fitting callers remains, narrow)
>
> Group 4 (re-warm; every hash, one release)
> - Resolves #2012
> - Addresses #2083 (Mali's GPS reads back numeric, cold, warm and across the cache transition; the row-by-row source verification is not done, narrow or close)
> - Addresses #2030 (`get_dataframe(columns=)`; migrating Malawi's readers is a Malawi re-warm, narrow)
> - Addresses #2089 (the file is hashed; scoping it to the tables that read it needs per-table hashing, narrow)
>
> Tracker only: close drafts for #1971, #2114 and #1983 (mapped to
> #2158-#2161 and a new issue) are in the ledger.
>
> Served changes, all measured cold in private roots against base: #2057
> (fractional Age at Country and Feature; ledger), #2038 (none on survey
> inputs; synthetic only), #2012 / #2083 (dtypes: the Wave API's bool and
> number columns, and at the Country API Senegal `plot_inputs`' `*_unlisted`
> flags and Mali `household_roster.MonthsSpent`; values and nulls equal),
> #2089 (Uganda `nutrition` rebuilds when the declaration changes), #2084
> (by ruling: Niger 2018-19 `food_expenditures(valuation='median_price' |
> 'own_price')` only, measured warm against `0cf0cb1c0` + `7045ca0a7`).
> Nothing else moves: a whole-branch sweep of every table of all 38
> countries through `Country`, cold and warm, base against `d842f3b81`,
> finds those changes and no other (1,094 reads, 41 differ, all
> attributed; per column and index level it compares dtype, null count and
> an order-insensitive value fingerprint, with no kwargs).  The censused
> cells were also compared frame by frame, at the Wave and Country APIs.
> At head, 1,319 tests passed, 3 skipped.  Hash probes with positive controls,
> tests, mutants, censuses and §6 questions: `.coder/ledger/sweep-framework-20261220.md`.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)

## Release measurements for v0.21.0

On 2026-12-25 the two revisions were development `0cd8a9241`, which
includes all 24 outstanding PRs, and `1ef6f468c` with the framework
changes. Both include #2213, #2376 and the survey repairs. These
measurements supersede the historical totals and draft issue text above.
The subsequent tests, fixture, guide, country notes, ledger and
coverage snapshot leave the data producers unchanged.

### A. Country calls and reuse of caches

We started each revision with an empty private data directory on the
same host, then repeated each call in a second process against that
revision's data. The comparison covered the default call to all 599
declared country and table combinations in 38 surveys. It compared
row and column content, index levels, types, missing counts, attributes
and normalized warning and error output for like reads across revisions.

Each pass returned 568 data frames containing 69,290,241 rows in
all and 12 dictionaries. The same 19 calls failed on both revisions.
Two calls in Armenia and two in Nepal lacked source files. The
remaining nine in Nepal and six in Peru had no configured wave source
for the request or a prerequisite. The only changes among the default
country results were the added `plot_labor.Derivation` annotations in
nine surveys and the `id_converted` metadata for Mali market prices.
Warnings and failures agreed across revisions for each pass. On both
revisions, repeating the calls produced fewer warnings than building
from scratch (1,392 versus 1,883).

- All 599 country fingerprints, 2,535 populated wave fingerprints and
  55 build fingerprints changed. The other 30 wave slots had no
  fingerprint on either side. Against v0.20.0, all 559 existing country
  fingerprints changed, with 40 new combinations in 13 surveys.
- In a separate upgrade test, normal reads after running v0.20.0,
  repeat reads and independent fresh builds agreed for nine tables.
  The test covered Uganda's shocks, assets and work questions, plot
  inputs for Nigeria and Senegal, Ethiopian plot labour, Mali's roster
  and new market prices, and Tanzania's roster.
- Liberia's `interview_date` uses `datetime64[s]` on a build and
  `datetime64[ms]` on a cache hit on both revisions. All 2,787 returned
  timestamps agreed at a common resolution. The stored table has another
  199 rows with no date. The public call drops those rows on both routes.

### B. Food expenditures at total basis

We ran `median_price`, `own_price`, `('own_price', 'median_price')`
and `purchase_gap_median` against the two populated data directories.
A third run with only the recipient screen disabled separates the effect
of excluding a price source from the effect of excluding a recipient.
Price changes are counts on aligned acquisition rows. Amounts refer to
the published expenditure tables and each survey's own currency.
The two rules can affect the same row. The counts overlap.

Of 22 surveys declaring `food_acquired`, 20 returned all four
valuations, covering 13,923,942 acquisitions per mode. Nepal and Peru
had the same unavailable inputs under all three conditions. The three
nonpurchase modes excluded 1,562 purchases in 14 surveys and flagged
463 recipients in 11 surveys (144 high and 319 low). The table counts
changes in the assigned price for each mode. Column two compares
development with the donor rule alone. Column three adds the recipient
rule. The last column compares development directly with both rules.

| Valuation | Changed by donor rule | Lost to recipient rule | Affected by either |
| --- | ---: | ---: | ---: |
| Median | 2,777 | 452 | 3,216 |
| Own | 13 | 32 | 45 |
| Own with median fallback | 2,575 | 452 | 3,015 |
| Purchase gap | 0 | 0 | 0 |

For the median, the two sets overlap on 13 acquisitions. For the
tuple they overlap on 12. The previous purchase-gap check already
withheld its own 45 flagged recipients and returned identical frames
and reports throughout. The retained amounts and counts reconcile
with the public reports by tail, survey and method.

In Ethiopia, repeating the median comparison with bare zone numbers
reproduces the earlier 513 repriced rows and a 2,560.04 birr increase.
Changing only the geographic key to the region and zone pair from
#2156 gives 469 repriced rows and a 66,358.67 birr decrease. Screening
the recipients then removes 871,537.67 birr, compared with 902,034.03
under the old grouping.

The #2213 exclusion of estimates identified by `Derivation` was already
in development. In Niger it excludes the same 9,355 purchases in 2018–19
under both derivation keys. They count once per row. The quantity rule
adds 203 exclusions across all rounds, bringing the total to 9,558. The
extra exclusions leave Niger’s assigned prices unchanged. Of the 17,464 nonpurchases
valued at a median in 2018–19, 5,191 use a cell from which an estimated
purchase was excluded. In Malawi 2024–25, 201 of 1,693 valuations checked
for local support have donors only outside the current district. They
cover 123 households. The country guide gives the call and its scope.

For Guatemala alone and pooled with Tanzania, each of the three
nonpurchase modes kept all three per-country reports. We compared the
contents with `Country`, checked row counts and summed spending, and
verified the Niger and Tanzania examples in the country guide.

### C. Recorded prices in pooled food data

The five surveys serving `Price` are GhanaLSS, Guatemala, Panama, Serbia
and Uganda. For each, we compared `Country.food_acquired`, its pooled
`Feature` view and `Country.food_prices` in `kgvalue`, `unitvalue`,
`kgprice` and `unitprice` modes. Only the pooled GhanaLSS price column
changed. Grouping the 5,446,545 source rows independently by the pooled
key reproduced all 1,737,905 results, including the missing entries.

GhanaLSS has 1,106,800 sums and 631,105 single reports at the pooled
grain. The nonmissing count falls from 1,708,137 to 40,017. Of the
1,669,936 changed values, 1,139,087 were ones created by dividing a
monetary amount by itself. Keeping visits preserves the 893,800 recorded
prices. The survey's `CONTENTS.org` reconciles the counts with #2376.

### D. Parquet types and kilogram exclusions

The writer census selected 20 tables in 15 surveys. We repeated 103
single-wave calls on each revision. Comparing the two revisions, 186
fields in 50 single-wave tables (42 rounds in 14 surveys) moved from text to boolean (175),
integer (5) or floating point (6). The boolean columns contain 430,821
false and 1,162,288 true values. All compared values agreed after type
conversion, including the missing masks. The corresponding country-level
types remained the same.

The #1480 check caught a change in the file used to build the Uganda
country result. The old manifest passed 333 of 335 checks on the new output. Only the
types and content fingerprint of `var/shocks.parquet` failed. Converting
the four `Affected*` fields of the pinned file from text to nullable
booleans reproduced the new file exactly, with 24,722 true values,
18,629 false values and 14,877 blanks. Reversing the conversion
reproduced the old fingerprint. The finalized data matched across
revisions. Commit `34d56fce1` updates these four types and the one
content fingerprint. All 67 entries and 335 fields are still required.
An independent review compared a cold result with a second process
reading the same cache. All 14 public columns, their types, missing
values and attributes agreed between revisions. Eight negative controls
detected changes to the expected output.

In a separate Uganda checkout we removed 12 kilogram exclusions and
ran `nutrition` with existing caches and again in a fresh directory.
The first read after the edit agreed with the fresh build, which changed
9,438 values across 13 nutrient columns in 23,777 rows. Restoring the
file restored the original results on both the next read and its repeat.

### E. Tests and independent review

The final country fallback and the wave fallback have different effects
on a wider file another process just published. The former leaves it
in place. A wave fallback for B can read B from a verified file covering
A and B, then store a result covering only B. We reproduced this with
the #1590 fixture. The next request for A rebuilt the union of A and B.
A subsequent request for both read them from the cache. The four
combinations of initial and follow-up requests and the 13 existing
fallback checks passed.

An independent review approved the implementation at `1ef6f468c`
after checking 620 tests without skips, 133 pricing probes and 15
calls with custom quantity columns. Six tests of concurrent publication
exposed a failed first read of file metadata on the preceding revision.
All six now reject the unverified output, while a payload decoding error
still propagates. Separate mutation tests detected all 57 changes to live
behavior. Replacing an initialization that the next assignment always
overwrites was a control.

The first full run after the fixture change at `34d56fce1` exposed
two #866 tests looking for a two-item assignment. The Make fallback
now returns a third value to identify a snapshot. Both failures
reproduced on their own. At `b234da60c` the tests find the live
country call in the syntax tree. They require the conditional eviction
immediately before that call on the same branch, and the final raise
when the build fails. All 18 tests passed on private copies of warm
tables, including nine deliberately corrupted caches. The guards
accepted four controls and rejected 11 changes to the control flow
or the call arguments.

The full suite on `327206d03` had
29,938 passes, 3,056 skips and 8 expected failures. The separate
complete Uganda comparison passed all 335 checks before pytest.
The targeted invariance and Uganda shock tests also passed (133).

### F. Packaged coverage

The release snapshot uses the full readiness check in each of 38
surveys. One run started with empty table caches at `34d56fce1` and
a local cache of the raw inputs. The other used the caches from the
country calls at `1ef6f468c`. After removing machine-specific path
prefixes from two Armenia error messages, the CSVs were byte-identical.
All 3,168 keys were unique. The row counts summed to the corresponding
country result for all 568 data frames. The full rebuild and the
journal update produced the same file.

Compared with development's 2,768 entries, this adds 401 and retires
one. Ethiopia now has five rounds of `nonfood_expenditures` in place
of the single undeclared entry. Of the original entries, 206 changed
row counts within a grade, 24 changed only the detail and 40 moved
to `sane`. Of these 40, 33 were `absent` and seven were `builds`.
The number graded `sane` rose from 1,708 to 1,900. No entry lost that
grade. Manual verdicts and the list of human-reviewed entries are
unchanged.

Rebuilding v0.20.0 separately gives a different comparison from
reading the published journal. Its 38 surveys returned 2,790 entries
and 1,721 graded `sane`. All 1,721 retain that grade. Of the 179 more
in v0.21.0, 144 are new entries and 35 were previously `absent`.

The configuration alone gives 3,167 entries. The extra entry is
Uganda's `fct`, with 15 rows and no wave index. Building the tables
also resolves 24 ID maps and shows which rounds country scripts serve.
Two Armenia entries still lack `INDSECA.dta`. Five existing `dropped`
entries remain. The two new ones are Nigeria's `consumption` for
`2018Q3` and `2023Q3`. Each annual series covers both visits and
appears in the post-harvest quarter only, with 9,952 rows across two
series in `2019Q1` and 4,715 rows in `2024Q1`. See the
[consumption guide](../../docs/guide/consumption.md) and
`tests/test_consumption_stage2.py`.

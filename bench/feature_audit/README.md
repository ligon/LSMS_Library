# Feature() cross-country audit harness

Systematically evaluate `ll.Feature('foo')` and `ll.Feature('foo')(**kwargs)`
across every declaring country, surface candidate issues, red-team them, and
file the survivors.

This depends on **GH #508** (`Feature.__call__` forwards per-feature kwargs —
`market`/`labels`/`units`/`age_cuts` — by signature introspection). Merged into
`development` on 2026-06-18.

## Two layers

1. **Deterministic wide-net** (`scan.py`) — no agents. Builds every feature and
   a per-feature kwarg grid, runs `diagnostics.is_this_feature_sane` per country
   plus cross-country *assembly invariants*, writes one JSON record per check to
   `results.jsonl`. Cheap; this is the wide net.
2. **Agentic triage + red-team + file** (`audit.workflow.js`, *planned*) — runs
   only on the warn/fail/error subset of `results.jsonl`. Each candidate is
   investigated, then independently red-teamed (mandate: *refute*), and only the
   survivors are filed. See "Downstream" below.

## Issue severity classes (the `severity` field)

| Class | Meaning | Caught by |
|------|---------|-----------|
| **A** | Loud — exception, empty frame, sanity `fail`. | deterministic |
| **B** | Assembly defect — index collapse / unnamed level (GH#325/#326), missing canonical level, row loss vs sum-of-parts. | deterministic |
| **C** | Silent semantic — units mode ~100% NaN, reaggregation total drift, kwarg cardinality change, unknown runtime warning. *Doesn't throw; needs judgement.* | deterministic flag → **agentic triage** |

## scan.py

```bash
# smoke (warm cache, fast)
python bench/feature_audit/scan.py --features food_prices --countries Uganda \
  --out /tmp/fa_smoke.jsonl

# full deterministic sweep (heavy). Cold = authoritative, and cold means an empty
# private data root.  Link the L1 blobs into it, or the sweep fetches them all into
# the temp directory.  LSMS_NO_CACHE=1 alone is soft: script-path wave parquets are
# still read, and each table it builds rewrites var/ in whichever root is set, so
# never run it against a shared root.  PYTHONPATH must name your checkout (CLAUDE.md,
# scrum-master addendum 3).
COLD=$(mktemp -d); ln -s /your/data/root/dvc-cache "$COLD/dvc-cache"
LSMS_DATA_DIR=$COLD PYTHONPATH=/abs/path python /abs/path/bench/feature_audit/scan.py \
  --features canonical --out bench/feature_audit/results/$(date +%F)/results.jsonl
```

Flags: `--features canonical|all|<names…>`, `--countries <names…>`,
`--phases 1,2`, `--limit-countries N` (smoke), `--out` | `--out-dir`.

**Resume (`--out-dir DIR`, GH #1906).** Instead of one `results.jsonl`, write
one `DIR/<feature>.jsonl` per feature, each ending in a completion marker
record (`phase: 9-complete`, `status: complete`) that records the scope:
country filter, phases, `--limit-countries`, `--include-no-microdata` and the
feature's `KWARG_GRID` entry.  A feature is written to `<feature>.jsonl.partial`
(truncated, never appended to) and renamed into place only when done, so a
killed sweep leaves nothing that looks finished.  A feature that lost a cell to
a timeout or a dead/crashed worker (`build_timeout`, `assembly_timeout`,
`kwarg_timeout`, `worker` error records) ends in a `9-incomplete` marker instead: its records are kept,
and it is rerun.  Rerun the same command and features already complete for the
same scope are skipped (logged as `[resume]`); a scope change reruns them.
On POSIX, `--build-timeout` bounds each standalone country build, the pooled
baseline build, and each option-grid variant with an interval timer, including
when the CLI runs the inner scans sequentially. A timed-out baseline is not
retried in the same feature scan, but the scan attempts the remaining variants.
Code blocked inside a native extension may not respond until that extension
returns.

`--build-timeout` is not part of the scope (a feature that lost nothing does
not depend on it).  `cluster.py --in DIR` reads the directory (markers, like
`pass` and `skip` records, are not candidates).  It skips, and names, any file
without a marker (and any `.partial`), names the incomplete ones, and refuses
(exit 2) to pool files whose markers record different scopes (`kwarg_grid`
aside) unless `--allow-mixed-scope` is passed.

When Site Q runs in strict mode, the scan and coverage matrix retain the
failure but omit its row-level detail from their reports. For row details, run
the Country or Feature call locally with `LSMS_QUANTITY_DETAIL=1`; without it
the message gives counts only.

**What it checks**

- *Phase 1a* — per country: `Country(c).<feature>()` + `is_this_feature_sane`
  (16 checks: index levels, null index, dup index, float-stringified IDs,
  non-canonical `format_id`, value constraints, …). Build error → Class-A finding.
- *Phase 1b* — `Feature(f)()` assembly: unnamed-level collapse, missing canonical
  core level (`market` legitimately drops `v` from household tables, never from
  cluster-grain ones, GH #1909), `market` adds `m`, row conservation
  per retained country against the observed distinct canonical keys.
  This allows deliberate visit-level collapse while still reporting a
  shortfall in canonical keys.
- *Phase 1c* (GH #1906) — cross-country comparability on the Phase-1b baseline
  frame, no extra build, flag only.  For each column carried by ≥ 2 countries:
  `comparability_vocabulary` — per country, values outside the canonical
  vocabulary (`data_info.yml` `spellings` keys, after its variant map; overlaps
  1a's `declared_spellings`, but on the assembled frame);
  `comparability_scale` — each country's median of strictly positive values
  more than 10× from the median of those medians (with exactly two countries,
  the pair ratio, `country: null`).  Monetary columns (local currency) and
  `Latitude`/`Longitude` are not scale-compared, nor, in a frame keyed by a
  unit `u`, any column whose value is in that row's own unit (`Quantity`,
  `KgFactor`); a column that states its unit (`*_kg`) still is.
  `comparability_currency` checks that monetary rows carry the declared
  local currency code for their country and wave, including redenominations.
  It does not compare nominal values across currencies or guess missing
  country/wave declarations.
- *Phase 2* — `Feature(f)(**kwargs)` over the per-feature grid in `KWARG_GRID`
  (units modes; `labels='Aggregate'`; `market='Region'`; an `age_cuts`; and,
  GH #1906, `basis='total'` ± `valuation=`, `period='week'`,
  `numeraire='PPP-2017'`, `volume_as_mass=False`, `market=` on a table with no
  `i` and on one whose index omits `v`, `labels=` on `community_prices`):
  units-mode NaN-rate blow-up (`units_all_nan`; `kwarg_all_nan` for the other
  value-transforming kwargs), a `market=` result left on a duplicated index
  where the baseline's was unique (`market_index_unique`: `v` dropped from a
  key that needed it), `labels='Aggregate'` additive-total conservation,
  kwarg cardinality change vs baseline, ignored-kwarg warnings.  Every
  generated table method has the same signature, so the signature alone
  cannot identify table-gated options. As of GH #1911, `Feature` uses
  the shared Country gate to raise on those options or invalid values before
  building a country. Phase 2 records such a refusal as `kwarg_build`.
  `KWARG_GRID`'s comment lists the gates, and a test keeps every grid entry
  inside one. All 16 canonical tables have an option variant. The market
  cases include both `cluster_features` and `community_prices`.

**Aggregate labels in Phase 2** (GH #1986)

- `labels_unavailable` records the countries in Feature's #550 declaration
  and the number of baseline rows they account for. It replaces the matching
  warning once. Unrelated warnings still surface. A declared country still
  present in the result remains in the comparison.
- `reaggregate_coverage` compares all named index levels except item `j`.
  The check also respects explicit currency, unit, period, `recall_days`,
  `size`, `UnitSize`, visit and survey key columns. Grouping by integer
  codes retains null keys and large identifiers. Missing and extra keys
  and rounds are counted separately. A missing baseline, ambiguous axes
  (including an axis in both index and columns) or no common keys yields
  a warning. The no-overlap warning is expected if all countries explicitly
  lack the requested labels. Duplicate key names block comparison. A
  duplicate amount name blocks only that measure. `ambiguous_baseline`
  and `ambiguous_result` identify these names. `ignored_duplicate_columns`
  counts repeated names outside the comparison. Checks using unambiguous
  columns and other options continue.
- `reaggregate_conservation` warns when a matched key's sum changes or
  a reported value is unparseable or nonfinite. The audit checks food acquisition
  Quantity and Expenditure, their respective derived measures and asset
  Value. Price tables get coverage and cardinality checks only. Sums use
  floating point to avoid integer overflow. An all-null sum stays null.
  The numeric tolerances are `rtol=1e-12` and `atol=1e-7`. Reports give
  counts without household keys or monetary totals.
- A country can sum single-precision data before Feature combines it with
  doubles from another country. `reaggregate_coverage` counts differences
  consistent with this rounding under `float32_rounding_keys`, by measure.
  Only a reduction to one row qualifies. Both columns must be floating
  point, every reported input must be exactly representable in float32,
  and the result must be the nearest float32 to the wider sum. Inputs and
  sum must be smaller than `2**24` in magnitude to preserve distinctions
  between consecutive integer units. A difference outside the ordinary
  tolerance by even one step away from this nearest value still warns.
  This evidence cannot establish the country's original dtype.
- `changed_rowcounts` counts matched keys where the number of rows changed.
  This triggers `kwarg_changes_rowcount` even when the total row count
  stays the same. Item consolidation alone raises no monetary warning.
- Resuming a directory reruns older Phase 2 files with an Aggregate cell
  once, since their markers predate the rounding and duplicate-name checks.

**Warnings and report ledgers** (GH #1906)

- Every captured warning is a finding.  In Phase 1a it is attributed to the
  country being built; in 1b/2 to the one country its message names
  (`Country/table…`, `Failed to load … for Country:`, `/countries/Country/`, …),
  else `country: null` (the pooled-population warning, the aggregated
  `labels=`/`units=` warnings).
- Guard warnings are classified by **type**, and their text is never copied
  (it can carry survey row identities): Site Q → `quantity_implausible` /
  `survey_kg_price`; Site I → `null_index_key`; Site C → `cluster_identity`;
  grain → `grain_collapse` (and `grain_conflict` for `reduce_to_agreed`).
  GH #2039: a grain finding is graded by its report's KIND, not its warning
  class.  A cell blanked by `reduce_to_agreed(on_conflict='na')` warns
  `GrainConflictWarning` cold and `GrainCollapseWarning` when replayed from a
  stamp; both are `grain_conflict` C, attributed to the (country, table) of the
  `cells_blanked` report (cold: the report the build filed; warm: the message
  prefix), and its drained report is `grain_conflict_report` C.  A destructive
  collapse stays `grain_collapse` / `grain_report` B.
  GH #1970 adds: the reported-`KgFactor` screen → `reported_kg_factor_price`
  (ahead of its parent `survey_kg_price`); a tier-C missing-value code →
  `suspect_code`; and three disclosures, `food_expenditure_coverage` and
  `labels_ambiguous` (`expected: true`) and `value_label`.
  Other than the structured label and units exclusions, everything else →
  `runtime_warning` with its text.
- GH #1970: `attrs` reports are drained the same way, counts only.  Phase 1a:
  `missing_codes` → `missing_codes_report` (`warn` only where tier-C cells were
  counted, else `pass`).  Phase 2: `food_expenditure_coverage` →
  `food_expenditure_coverage_report`; `labels_ambiguous` →
  `labels_ambiguous_report` (its example dict is not copied);
  `units_unavailable` → `units_unavailable`, which consumes Feature's matching
  aggregated warning as `labels_unavailable` does.
- The ledgers are drained into structured records with whitelisted metrics:
  Site B → `null_content`; Site I → `null_index_report`; Site C →
  `cluster_identity_report`; grain → `grain_report`.  Phase 1a drains the cell's
  `(country, feature)`; Phases 1b/2 drain new reports from assembly-specific
  sites (a `Feature`-level collapse, a `market=` label gap).
  Site Q → `quantity_report` for reports newly filed during each build,
  including reports from a source table read through a derived feature.
  The report keeps the source table, wave, screened column, direction and
  counts. It omits offender rows and individual quantities or ratios.
  The warning findings remain useful when a screen fails before filing
  a report, or when a warm read repeats one already recorded.
- `index_levels_match_scheme` does not report a `v` that `_finalize_result`
  joined from `sample()`.

**Output** — `results.jsonl`, one record per check (pass included). Each carries a
stable `fingerprint` = `feature|country|kwargs|check` for downstream dedup. The
warn/fail/error subset is the candidate-finding list.

**Fingerprint migration (GH #1906).**  These changes move fingerprints, so an
`audit-key:` filed from a sweep before them will not match the same finding in
a sweep after them.  Dedup across the boundary on `feature` + `check` (after
the mapping below) + the record's `country`, not on the old key string.

| before | after |
|---|---|
| `f\|ALL\|kw\|runtime_warning` | `f\|<Country>\|kw\|runtime_warning` wherever the warning is attributed (every Phase-1a warning; in 1b/2, the one country the message names).  Cross-country warnings keep `ALL`. |
| `f\|ALL\|kw\|quantity_implausible` / `survey_kg_price` (1b/2) | `f\|<Country>\|kw\|…` where the message names a country |
| `runtime_warning` for a Site I / Site C / grain / reduce_to_agreed / valuation-ladder warning | `null_index_key` / `cluster_identity` / `grain_collapse` / `grain_conflict` / `valuation_ladder`, with a fixed detail |
| `f\|<C>\|\|index_levels_match_scheme` for a `v` joined from `sample()` | `f\|<C>\|\|index_levels_v_joined`, status `pass` |
| — | new: `quantity_report`, `null_index_report`, `cluster_identity_report`, `grain_report`, `kwarg_all_nan`, `market_index_unique`, `comparability_vocabulary`, `comparability_scale`, `comparability_currency`, and `9-complete` / `9-incomplete` markers under `--out-dir` |
| `grain_collapse` B for a replayed `cells_blanked` warning, `grain_report` B for its drained report; an unattributed cold `grain_conflict` (GH #2039) | `grain_conflict` C, `grain_conflict_report` C; `f\|<Country>\|kw\|grain_conflict` where the build filed one report |
| `survey_kg_price` for a reported-`KgFactor` warning; `runtime_warning` for a coverage, ambiguity, suspect-code or value-label warning, and for the `units=` Contract-B warning (GH #1970) | `reported_kg_factor_price`; `food_expenditure_coverage` / `labels_ambiguous` / `suspect_code` / `value_label`; `units_unavailable`; new: `food_expenditure_coverage_report`, `labels_ambiguous_report`, `missing_codes_report` |

`runtime_warning` fingerprints were never one-per-message (every warning of a
feature shares one key); attributing them makes them one-per-country, not
one-per-message, so an issue filed against one warning text still needs the
detail to dedup.

### Deliberate caveats (no silent caps)

- Couples to a few private helpers (`feature._canonical_index_levels`,
  `diagnostics._PROPERTY_FEATURES`). Stable within the repo; an internal tool.
- **Flag, don't judge.** Row deltas / NaN blow-ups / total drift are emitted as
  `warn` *with the numbers*. Whether each is a bug or by-design (units' documented
  "no silent fallback", the GH#501 additive collapse, no-microdata countries
  Nepal/Armenia/Timor-Leste-2001/Guatemala that *expectedly* warn `Failed to
  load`) is the red-team's call.
- Index-name equality is intentionally **not** asserted: `Feature` legitimately
  widens the index (`currency` level for monetary tables under default
  `currency='index'`; `m` under `market`) and `market` drops `v` on household
  tables (not on cluster-grain tables, GH #1909). We check only
  unnamed levels and missing canonical core levels.
- Warm vs cold cache: warm sweep is fast but a stale L2 parquet could mask/fake a
  finding. Red-team reproduces survivors **cold**, in an empty private `LSMS_DATA_DIR`,
  from `/tmp`.

## cluster.py — collapse findings to root-cause patterns

```bash
python bench/feature_audit/cluster.py \
  --in  bench/feature_audit/results/<date>/results.jsonl \
  --out bench/feature_audit/results/<date>/clusters.json
```

The full sweep emits ~565 candidate findings, but most share a root cause (one
schema mismatch in 30 countries; one repeated warning) or are by-design. This
clusters the warn/fail/error records by `(check, severity, normalized-detail)`
— numbers/countries/paths stripped from the detail — into ~56 patterns sorted
hardest-first (`fail` → severity B → count). `clusters.json` is the input to the
workflow. Fanning an agent per *raw record* would just re-derive the same
handful of causes 30× over; fan per *cluster*.

## audit.workflow.js — triage → red-team → file (Workflow tool)

Multi-agent orchestration; requires explicit opt-in to run. Pass the clusters as
`args` (the JS sandbox can't read files):

```
Workflow({ scriptPath: 'bench/feature_audit/audit.workflow.js',
           args: { clusters: <parsed clusters.json>, file: false,
                   repo: '<abs repo>', py: '<abs>/.venv/bin/python',
                   resultsDir: '<abs>/bench/feature_audit/results/<date>' } })
```

- **Triage** (`pipeline`, one agent/cluster): classify real-bug / by-design /
  false-positive / harness-artifact, with a repro and a number per claim.
- **Red-team** (`parallel`, 3 lenses per real-bug — cold-repro, by-design
  contract, source-truth): each tries to *refute*; default-refute-if-uncertain;
  a majority refute kills it. A collapse/row-loss finding is only refuted if
  losslessness is *proven* (skill caveat).
- **File** (one agent): writes `audit_memo.md` + `confirmed_issues.jsonl`, dedups
  against `gh issue list --state all --search "<fingerprint>"`, and — only when
  `file: true` — runs `gh issue create` (labels `feature-audit` + class +
  `auto-filed`, `audit-key: <fingerprint>` in the body for idempotency).
  Default (`file: false`) is a **dry run** → `would_file.jsonl`.

## Downstream — `audit.workflow.js` design notes

Consumes the warn/fail/error records (via clusters):

- **Phase 3 — triage** (`pipeline`, one agent per finding): read source config +
  transform + contract (CLAUDE.md, `.claude/skills/cross-country-features`,
  CONTENTS.org); classify real-bug / by-design / harness-false-positive; return a
  minimal repro and *a number for every claim*.
- **Phase 4 — red-team** (`parallel`, 2–3 skeptics per survivor, distinct lenses):
  (a) stale-cache — re-run cold from `/tmp`, vanishes ⇒ stale; (b) by-design
  contract; (c) source-truth (read the Stata variable *label*, cross-validate
  values). Default-refute-if-uncertain, majority kills. *Caveat from the skill:* a
  collapse-dismissal that didn't **prove** losslessness is flagged for human eyes,
  not auto-killed (interview_date's visit-drop was wrongly ruled benign once).
- **Phase 5 — file the survivors** ("passes"): per-feature markdown memo +
  `confirmed_issues.jsonl`, then **GitHub issues** —
  - title `[feature-audit] {feature} / {country}: {symptom}`
  - body: classification, exact repro (the `Feature(...)` call + `/tmp` +
    `LSMS_NO_CACHE=1`), every number, red-team verdict + which lenses, memo link,
    and `audit-key: {fingerprint}` for idempotency.
  - labels `feature-audit` + class (`assembly-defect`/`silent-corruption`) +
    `auto-filed`.
  - **dedup**: `gh issue list --search "{fingerprint}"` skips any match *open or
    closed* (closed ⇒ a human already triaged it; don't refile).
  - **dry-run by default**: writes `would_file.jsonl`; actual `gh issue create`
    only under an explicit `--file` flag.

`ISSUES.md` stays human-maintained and is never auto-modified (CLAUDE.md rule).

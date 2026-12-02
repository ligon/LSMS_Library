# Prior-Art Ledger — GH #1909: `market=` on a cluster-grain table drops `v`

> Per-task ledger. Inherits `.coder/ledger/STANDING.md` (§0); cites `CLAUDE.md`
> and `lsms_library/data_info.yml` rather than re-copying them. Tracker #1906.

**Search tier used:** ripgrep + git floor. The `gitnexus` MCP server failed to
connect in this session (CLAUDE.md "Code intelligence: GitNexus is OPTIONAL"),
so `rg` call-site sweeps stand in for `gitnexus_impact`.

## §1 Task, restated
`market=<col>` is a kwarg of every generated data method (`Country.__getattr__`,
`country.py` `def method(... market=None ...)`) and of `Feature.__call__`.  It
calls `Country._add_market_index(df, column)`, which mints an index level `m`
from `sample()[col]` at household grain `(i, t)`, falling back to
`cluster_features[col]` at cluster grain `(t, v)` via `_market_lookup`, and then
DROPS `v` ("m supersedes it").  On a household table `i` survives and the index
stays unique.  On a table whose unit IS the cluster -- indexed by `v` with no
`i` (`cluster_features (t, v)`, `community_prices (t, v, j, u, variety, visit,
obs)`, Tanzania `community_cluster_xwalk (t, v)`) -- dropping `v` leaves no
unit identifier: the index is silently non-unique when `sample()` lacks the
column, and the household merge `left_on=['i', 't']` raises `KeyError: 'i'`
when it carries it.  Fix: on a frame with `v` and no `i` level, keep `v`, add
`m` beside it, and resolve `m` from `cluster_features` on `(t, v)` only.
Household tables unchanged.  `Feature` must stop dropping `v` from the
canonical list for such a table.

## §2 Existing machinery (this task's area)

| symbol | path:line (base 3364ad412) | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `Country._add_market_index` | `lsms_library/country.py:3655` | mints `m`: HH `sample()[col]` on `(i,t)` first, then cluster `_market_lookup` on normalised `(t,v)`; keeps unlabelled rows with `m` NA; drops `v`; inserts `m` after `t`; copies `attrs` | `tests/test_add_market_index_keeps_unlabelled.py` (stub, household), `tests/test_add_market_index_dedup.py` (Uganda shocks, GH #266, requires_s3), `tests/test_gh1592_market_sample_refusal.py`, `tests/test_failure_is_not_absence.py::TestMarketLookup` -- **all household frames (`i` present); none cluster-grain** | **extend** (cluster-grain branch) |
| `Country._market_lookup` | `country.py:3383` | cached `(t, v) -> m` frame from per-wave `cluster_features`, categorical-mapped, `drop_duplicates(['t','v'])`; raises `KeyError` if column absent, `RuntimeError` if no data | `tests/test_gh1440_cold_market_loader.py`, `test_gh1440_market_mapper_parity.py` | **reuse unchanged** (its raise sites are GH #1913's; out of this diff) |
| `_normalize_v` (closure in `_add_market_index`) | `country.py:3689` | normalises cluster ids for the join (`'12.0'`->`'12'`, `'007'`->`'7'`) | via the tests above | **reuse for the join KEY only**; must not rewrite the served `v` |
| `Country._report_unlabelled_markets` | `country.py:3800` | Site I family report for `m` NA rows (`NullIndexKeyWarning` / `LSMS_READ_STRICT`) ; tolerates no `i` (households=None) | `test_add_market_index_keeps_unlabelled.py` | **reuse unchanged** |
| `Country._join_v_from_sample` | `country.py:3469` | API-time `v` join for household tables | STANDING §2 | not used on the cluster branch (frame already has `v`) |
| `Feature.__call__` market canonical handling | `lsms_library/feature.py:1216-1240` | under `market=`: drop `v`, append `m` to `canonical_levels` and `required_levels` (GH #511) | `tests/test_feature_required_index.py::test_market_replaces_required_v_with_required_m`, `::test_all_invalid_keeps_baseline_empty_shape_and_requested_requirements` -- household tables only | **extend** (keep `v` when canonical has no `i`) |
| `_harmonize_country_frame` / `_select_kept_shape` | `feature.py:828` / later | reorder to canonical by name; drop undeclared extra levels then `_collapse_duplicate_index` | cross-country-features skill §2–3 | reuse; this is what would collapse a kept `v` if canonical still said `[t, m]` |
| `index_info` | `lsms_library/data_info.yml` Index Info | `cluster_features: (t, v)`, `community_prices: (t, v, j, u, variety, visit, obs)`; no other registered table has `v` without `i` | `_canonical_index_levels` | reuse: "no `i` in canonical" is the cluster-grain test |
| generated docs | `scripts/gen_data_method_docs.py` HEADER + `doc_parts` in `country.py` | `docs/guide/data-methods.md` is GENERATED; `tests/test_api_discoverability.py::test_generated_data_methods_page_is_current` | yes | edit generator + `doc_parts`, regenerate |

## §3 Definitions & conventions in force
- **`v`** = sampling-cluster id owned by `sample()` and `cluster_features`
  (STANDING §3; CLAUDE.md "`sample()` and Cluster Identity"). `cluster_features`
  "owns" `v` and is the only feature table allowed `v` in its declared index
  (CLAUDE.md rule list).
- **Cluster-grain community tables**: `community_prices.v` is "the native
  grappe/EA, the sample() keyspace" for 11 of 12 countries per their
  `data_scheme.yml` comments; **Tanzania is the exception** -- its
  `community_prices.v` is the community questionnaire's `interview__key`
  (`Tanzania/_/data_scheme.yml` `community_cluster_xwalk` comment, #442 / #113).
- **`m`** is minted at READ time only; never baked into parquets (CLAUDE.md
  "Gotchas": `other_features` obsolete; `m` added on demand).
- **Unlabelled market rows are KEPT with `m` NA and reported** (GH #1424;
  CLAUDE.md Site I "The minted `m` level").
- **`attrs` rule**: survive only when every input agrees; copy explicitly
  after a merge (CLAUDE.md "Panel ID Transitive Chains").

## §4 Invariants & assumptions
- Household path must be behaviour-identical (pinned by the four test files in §2).
- Row count conserved; no Cartesian multiplication (GH #266). The cluster
  lookup is `drop_duplicates(['t','v'])` on RAW keys; after `_normalize_v` two raw
  ids could collide -> must be unique on the normalised key before merging.
- The served `v` (and `t`) values must be byte-identical to the no-`market`
  call: `out.droplevel('m')` frame-equals `df`. (The household path's in-place
  `flat['v'] = _normalize_v(...)` is harmless only because `v` is then dropped.)
- Core never aggregates (CLAUDE.md "Grain Collapse"): no modal household label
  may be computed for a cluster.
- Cache: `_add_market_index` is outside every build closure
  (`tests/test_failure_is_not_absence.py::test_no_handler_edit_can_move_a_build_fingerprint`;
  GH #1592 ledger §9 measured 0/450, 0/1895, 0/35, 0/186); `feature.py` is
  read-path (CLAUDE.md "Derived Values" cache paragraph). To be re-measured.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| cluster-level `m` label | reuse `_market_lookup` | it is exactly `(t, v) -> m`; the issue's fix direction |
| join key normalisation | reuse `_normalize_v` on temp key columns | same matching rule as the household fallback; keep served `v` raw |
| unlabelled reporting | reuse `_report_unlabelled_markets` | Site I family, no new lever |
| cluster-grain detection | new 1-line predicate (`'v'` level, no `'i'` level) | no existing helper names "cluster grain" at frame level |
| Feature canonical under market | extend existing branch | keep `v` when canonical has no `i`; keep `m`'s existing append placement |

Rejected: the `TypeError` alternative (refuse `market=` on cluster tables) --
the preferred fix is well defined because `cluster_features` is keyed on the
same `(t, v)` the frame carries.

## §6 Open questions for the human
- `m` placement: Country serves `(t, v, m, ...)` (`m` beside `v`, per the issue);
  Feature keeps its existing "append `m` last" canonical rule, so Feature serves
  `(country, t, v, j, u, variety, visit, obs, m)` for community_prices -- the
  same Country/Feature order mismatch household tables already have.
- Tanzania `community_prices(market=...)`: `v` is not in the cluster_features
  keyspace, so every row is expected to come back `m` NA with the warning.
  Proper labelling would go through `community_cluster_xwalk` -- not in scope.

---
### Phase 3 — verification (fill at task end)

- `Country._add_market_index` cluster-grain branch — **OK (§5, §4)**: reuses
  `_market_lookup` (no new lookup), `_normalize_v` only on temporary
  `_t_key` / `_v_key` columns (served `t`, `v` untouched; real data:
  `out.droplevel('m')` frame-equals the no-`market` call on Albania, Benin,
  Malawi `cluster_features` and Benin, Malawi `community_prices`), and
  `_report_unlabelled_markets` (Albania `cluster_features(market='Rural')`:
  897 of 1,827 rows kept with `m` NA and warned -- 2003/2004 carry no
  `Rural`). No row selection: two raw ids normalising to one key with
  different labels raise `MergeError` (§4 "core never aggregates"); measured
  to fire on none of the calls above.
- Household path — **OK (§4)**: textually unchanged below the early return;
  Albania and Malawi `household_roster(market='Region')` frame-equal and
  `attrs`-equal base vs tip; the four §2 test files pass.
- `Feature` canonical/required levels — **OK (§2)**: `keep_v` = canonical has
  `v` and no `i`; `m` keeps its existing append placement, so Feature serves
  `(country, t, v, m)` and `(country, t, v, j, u, variety, visit, obs,
  currency, m)`. Base frame equals tip frame minus `v` (same `m`, same row
  order) for Albania/Benin `cluster_features` and Benin `community_prices`.
- Cache — **OK (§4)**: metadata census base `3364ad412` vs tip, all 38
  countries: 0 of 544 `_table_cache_hash`, 0 of 2,258 `Wave._input_hash`
  (30 `None` both sides), 0 of 41 `build_transforms_fingerprint`, 0 of 157
  `framework_imports_fingerprint` moved; positive control (no-op statement
  in `df_data_grabber`) moved 544, 2,228, 41 and 56.
- Tests: `tests/test_gh1909_market_cluster_grain.py` (16; 13 fail on base,
  the 3 that pass on base pin unchanged behaviour). Source-free market set
  (15 files incl. the new one, `test_build_transform_hash.py`,
  `test_api_discoverability.py`): 1,055 passed, 0 skipped. Data set (12
  files, private cold root): 801 passed, 100 skipped, 4 xfailed; the
  `test_add_market_index_dedup.py` Uganda tests ran (none skipped).
- Out of scope, reported: Tanzania `community_prices.v` is `interview__key`
  (§3). Measured: base served `(t, m, j, u, variety)` with all 17,699 `m` NA
  and 17,446 duplicated; tip serves `(t, v, m, j, u, variety)`, unique, all
  17,699 `m` NA and warned (same for `community_cluster_xwalk`, 587 rows).
  A real label would go through `community_cluster_xwalk`.
- `_report_unlabelled_markets(cluster_grain=True)` — **OK (§2 reuse)**: the
  shared message said "no label in sample() or in cluster_features()" and
  advised wiring `sample()`, which the cluster branch never reads (Albania
  `Rural` is in `sample()`). The cluster branch now names
  `cluster_features()` only; the household message is byte-identical and no
  household count is taken. Census re-run after it: 0 / 0 / 0 / 0 moved.
- Further real-data checks (tip, private root): Uganda `cluster_features`
  `market=` Region / District / Rural raised `KeyError: 'i'` on base; tip
  serves `(t, v, m)`, 4,964 rows, unique, `m` NA on 171 / 328 / 551 rows.
  On every `cluster_features(market=col)` measured (Albania, Benin, Malawi,
  Uganda) `m` equals the row's own `col` wherever that is non-null and is NA
  exactly where it is NA. `Feature('community_prices')(['Malawi',
  'Tanzania'], market='Region')` and `Feature('cluster_features')` on the
  same pair: `droplevel('m')` frame-equals the no-`market` call (100,334 and
  5,622 rows). The `MergeError` refusal fired on none of the 5 countries
  measured; it is unmeasured elsewhere.
- Not changed: `bench/feature_audit/scan.py` check (2) discards `v` from the
  core levels under any `market=` and its docstring says "market drops v";
  that is now lax (not wrong) for cluster tables. Left for #1907, which is
  changing that harness.

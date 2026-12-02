# Prior-Art Ledger -- GH #1829 proven empty logical visit (ruling option B)

Inherits `.coder/ledger/STANDING.md` sections 2-5, `CLAUDE.md` (Cache Behavior,
build_transform fingerprints) and `lsms_library/data_info.yml`; this ledger
records only task-specific machinery and decisions.
Search tier: ripgrep + git floor (no gitnexus in this worktree). Issues read in
full on 2026-12-02: #1829 (body + ruling comment 2026-12-01), #1281, #1831,
#1546, #1824 (closing comment with the regression test), #1897 (ruling),
plus the coordinator's options memo.
Base: development `44a92158d`. Line numbers below are at that base.

## §1 Task, restated

Nigeria `housing` is a script table (`materialize: make`) with one wave script
per physical folder; each script writes rows for ONE of the folder's two
logical visits (W1 `2010-11/_/housing.py` writes only `2011Q1`). A cold
`Country('Nigeria').housing(waves=['2010Q3'])` therefore gets a zero-row
slice from its own wave build, which `load_from_waves` does not accept as a
proved empty (script tables have no `data_info.yml` resource), so it falls
through to the per-wave legacy `run_make_target(wave=w)` (6840) whose Make
targets include the country rule `$(VAR_DIR)/housing.parquet`
(`Nigeria/_/Makefile:146-150`), and then to the country fallback (6963). That
builds every folder: with only W2's input refused the W1-only request raises;
with all inputs it publishes other visits' rows under a manifest naming only
`2010Q3`.

Ruling (@ligon, 2026-12-01, option B): a cold request for a logical visit
whose OWN wave build returns a valid zero-row result is answered with that
typed empty and does not reach the country Make target. A configured DVC stage
takes precedence. The proven empty is served, never stamped into the coverage
manifest (no fielding verdict). The proof's own validated output is handed to
the ordinary builder so a cold positive call runs W1 once. The change stays
outside the fingerprinted orchestrators; re-measure the fingerprint footprint
(the 2026-11-27 trial moved 24 country + 240 wave fingerprints, all Nigeria).
Make compatibility, the country concatenator, the #1831 writer race and the
#1897 all-wave `sample` join are unchanged.

## §2 Existing machinery

| Symbol | Anchor at base | Role / tests | Decision |
|---|---|---|---|
| `Country._aggregate_wave_data` | country.py:6178 | `@build_transform()` orchestrator; its AST is in EVERY table's fingerprint (`_build_registry.py`, ledger 891 §8) | Do not edit. Call unchanged |
| `load_from_waves` / `build_wave` / `use_legacy` | country.py:6695 / 6743 / 6835-6842 | per-wave build, `successful_empty` needs a YAML resource (6770-6774); legacy fallback not `wave_only` | Do not edit; route around |
| constructed-empty exit, country fallback | country.py:6918-6929, 6963-6982 | closed when `_has_country_builder` is True (Nigeria `_/housing.py`) | Unchanged |
| `load_dataframe_with_dvc` gate call, #891 union, stage resolution, no-Repo route | country.py:7076, 7111, 7156, 7505 | warm serve, union rebuild, configured stages, write | Unchanged; proof runs only where the gate would miss |
| `Country._read_l2_country_cache` / `_inspect_l2_country_cache` | country.py:5140 / 5236 | excluded read gate; also called by `fresh_make_country` (7602) and borrowed-input (6092) | Not hooked (shared by the make backend); its legacy-mode primitives reused for the warm pre-check |
| `cache_freshness`, `Country._cache_covers_waves`, `read_parquet_cache_waves` | local_tools.py:3933, country.py:5000, local_tools.py:3866 | gate primitives (hash grade, #891 manifest + legacy migration) | Reuse for "would the gate serve this request" |
| `Country._read_assumed_fresh_cache` | country.py:5400 | `assume_cache_fresh` serve by manifest coverage | Mirror its coverage rule in the pre-check |
| `Country._resolve_materialize_stages` | country.py:3034 | dvc.yaml stage map, all-or-none per request | Reuse per visit (as GH #381 code at 6713) for stage precedence |
| `Wave.grab_data` script branch | country.py:2510-2610 | `_fresh_script_parquet` read gate, `_build_wave_script_target`, map_index, `check_adding_t`, `t == year` filter, origin `parquet` | Reuse unchanged to slice the proof bytes to each visit |
| `Wave._fresh_script_parquet` | country.py:2083 | EXCLUDED script-path read gate, returns `(path, frame, force)` | Extend: return this request's handed proof bytes first |
| `_evict_hashless_wave_caches` | country.py:5476 | deletes hashless `*/_/T.parquet` at every descent | Unchanged; retained copy lives in a `.lsms-wave-handoff-*` subdir it does not glob |
| #1748 invocation-owned output (`_WAVE_RESULT`, `_WAVE_RESULT_PARENT`, `_WAVE_HANDOFF_PREFIX`, `_publish_parquet`) | local_tools.py:3686-3715; caller country.py:6497-6512, 6560-6572 | child links its completed file into the parent's private dir before publishing; tests `tests/test_gh1748_wave_script_handoff.py` | Reuse as the producer proof (owned bytes, survives post-exit replacement, no-output and fail-after-write are not proofs) |
| `try_script` direct wave run | country.py:6497 | `[sys.executable, script]`, cwd script dir, `_script_subprocess_env(countries_root)` | Mirror (closure is not callable from outside); the issue's verified W1 selector takes this route |
| `_read_parquet_with_index_policy` | local_tools.py:2150 | grab_data's strict decoder for new script output | Reuse |
| `_augment_index_from_related_tables`, `_normalize_dataframe_index`, `id_walk` | country.py:3934, 10728 | load_from_waves stage 2 per wave | Reuse on the empty slice, same order |
| `_finalize_result`, `_assert_built_required_columns`, `_is_script_path`, `_is_constructed_empty` | country.py:4359, 5584, 5645, 1325 | orchestrator `finish_frame` (7565) | Reuse identically for the served empty |
| `_CONSTRUCTED_EMPTY_ATTR` marker | country.py:1322 | an answer, never cached | Reuse on the proven empty |
| `_label_selection`, `_log_issue` | country.py:449, 1093 | public dispatch context and failure log | Keep around the new route |
| `Country.__getattr__` public method | country.py:8059, call at 8471 | not reached by the fingerprint walk (dunder) | Route the ordinary table call through the new method |
| `test_all_data_schemes` | country.py:8766, call 8780 | diagnostic direct `_aggregate_wave_data` call | Route through the same method |
| GH #1824 regression fixture | tests/test_gh1824_nigeria_w1_ph_coping_cold.py | real Nigeria metadata/scripts/Makefile/GNU Make, invented in-tree sources, `ROUND_COVERS` covers for the all-wave `sample` join, no-stage and no-Repo routes | Reuse its fixture style for housing |
| GH #1590 stage fixtures | tests/test_gh1590_wave_failure_manifest.py:256-300 | fake `Repo` + `_resolve_materialize_stages` | Reuse for the configured-stage control |
| `Country._probe_country_builder` dry run | country.py:5781 | `make -n` rule probe, C locale, any doubt is conservative | Reuse its form for the wave target (`_wave_target_has_rule`), so the proof's direct run happens only where grab_data's Make call has a rule (or make is absent and grab_data runs the script directly too) |
| `Country.wave_folder_map` | country.py:3064 | logical wave -> physical folder | Reuse to define the scope: logical visits sharing a folder (GhanaAHIES, Nigeria, Tanzania at base) |

## §3 Definitions in force

- Coverage manifest records waves whose build COMPLETED (#1599 / #1590, CLAUDE.md Cache Behavior); a proven empty is served but NOT stamped (ruling D1c), like the constructed-empty marker (country.py:1315-1333).
- Producer proof (ruling D1a = P): V's own folder producer completed in THIS invocation, its output bytes are owned by the invocation, decode with the managed reader, carry the declared required columns, belong to the folder's own logical visits, and V's slice is empty. Not proof: footer, arbitrary zero rows, exit status alone, legacy pathname, a no-output success (#1829 body "Remaining implementation"; #1824 acceptance).
- A configured stage outranks the folder proof (#1829 body, ruling "Stages").
- No fielding verdict, no Wave declaration change (#1829 body; #1281 2026-11-27).
- #1897 ruling: a household request still builds every wave's `sample` for the `v` join; documented, not changed here.

## §4 Invariants

1. No edit to `_aggregate_wave_data` or any callable its closure reaches; the new code is called only from unwalked (`Country.__getattr__`, `test_all_data_schemes`) or excluded (`Wave._fresh_script_parquet`) code. Measure all 38 countries' fingerprints base vs candidate.
2. Warm requests a fresh (or assumed-fresh) country cache covers run no producer: the proof runs only for requested visits the gate would not serve.
3. Explicit `LSMS_BUILD_BACKEND=make` and JSON tables are untouched; full-country requests keep the country builder.
4. A producer failure raises the original `CalledProcessError` and nothing runs after it (no builder, no W2, no write).
5. The handed bytes are valid only inside one public call (ContextVar scope, removed on exit) and only for the exact managed wave output path and table they were produced for.
6. Proven-empty visits never reach a writer; remaining visits go to the unchanged builder, whose manifest therefore never names a proven visit.

## §5 Reuse decision

| Need | Decision | Reason |
|---|---|---|
| Producer run with owned bytes | Reuse #1748 protocol; mirror `try_script` (~6 lines) | closure inside the tagged orchestrator; its body cannot be called or moved without moving every hash |
| Visit slice | Reuse `Wave.grab_data` via handed bytes | identical map_index / t filter as the builder |
| Warm pre-check | Reuse `cache_freshness` + `_cache_covers_waves` (+ manifest for assumed-fresh) | the gate's own primitives, legacy (footer) mode; no decode |
| Stage precedence | Reuse `_resolve_materialize_stages` per visit | same rule as GH #381 |
| Served empty | Reuse stage-2 helpers + `finish_frame` steps + constructed-empty marker | same typing as a positive build, never cached |
| Handoff to builder | Extend excluded `_fresh_script_parquet` | the only non-fingerprinted seam on the builder's script read path |

Scope decision. The proof applies only to LOGICAL visits, i.e. waves that share
a physical folder with another wave. That is the #1829/#1281 class (one folder
script writing a sibling visit's rows) and the issues' own term; single-visit
folders keep the ordinary route until their own producer evidence exists
(#1824 acceptance: "Other script routes need their own producer evidence before
admission"). At base this reaches GhanaAHIES (7 script tables), Nigeria (9) and
Tanzania (9).

Skipped compilers. A static scan of every country `_/<table>.py` that sits
beside wave scripts (81 pairs; 13 in shared folders: Nigeria 8, Tanzania 5)
(`scan_script_data_refs` plus a table-method grep) flagged no input other than
the table's own declared wave outputs; the few flagged literals were those
outputs' file names or docstring mentions (Tanzania and Ethiopia also id_walk). With explicit ownership (`wave_folder_map`)
those compilers can place a visit's rows only from its own folder's output, so
skipping them for a visit whose folder output holds none drops no row. Static
evidence, not a proof for future compilers.

## §6 Open questions

- Mixed requests (an empty and a positive visit): handled by narrowing the builder's request to the unproven visits. The ruling names single-visit coverage; narrowing is the same rule applied per visit. Flag in the report.
- A gate miss for a degraded (#675) or unreadable cache that the footer pre-check reads as covered keeps the base route. Rare; flag.
- Parallel wave workers (`LSMS_BUILD_WORKERS>1`) inherit the handoff only through fork; otherwise the builder re-runs the producer (correct, one extra run). Flag.

---
### Phase 3 -- verification (head 1b432e35c, 2026-12-02)

- `Country._serve_with_proven_empty_visits` -- OK (§2, §4.1, §4.6): calls the
  unchanged `_aggregate_wave_data` for every unproven visit; the served empty
  carries `_CONSTRUCTED_EMPTY_ATTR` and reaches no writer.
- `_proven_visit_candidates` / `_servable_cached_waves` -- OK (§2, §4.2, §4.3):
  gate primitives in footer form; `_resolve_materialize_stages` per visit;
  `_wave_target_has_rule` is the `_probe_country_builder` dry-run form. Not a
  REINVENTION of the gate: the gate decodes on a hit and is shared by the make
  backend, so it cannot be the pre-check.
- `_prove_empty_visits` -- OK (§2, §3, §4.4): #1748 `_WAVE_RESULT` handoff,
  `_read_parquet_with_index_policy`, `grab_data` slice, load_from_waves stage-2
  helpers; mirrors `try_script`'s direct run (closure, not callable).
- `_finish_proven_empty` -- OK (§2): `finish_frame`'s two calls.
- `_handed_wave_output` + `Wave._fresh_script_parquet` hook -- OK (§4.5):
  ContextVar scoped to one public call; keyed on country, table, path.
- Fingerprints: base vs head over all 38 countries, metadata only: 0/556
  country hashes, 0/2,293 wave hashes (30 unhashable on both), 0/41 table
  build fingerprints moved.
- New tests (`tests/test_gh1829_nigeria_w1_pp_housing_proven_empty.py`, 15):
  head 15 passed; development 44a92158d 10 failed (the 8 cold empty-visit cases,
  the mixed request and the structural pin) and 5 passed (stage precedence,
  two producer failures, covered warm cache, explicit Make). Mutants: removing
  the stage check fails the stage test; removing the handoff fails the mixed
  and cold PP tests (two W1 runs).
- `tests/test_gh1824_nigeria_w1_ph_coping_cold.py` (counts the W1 producer by
  either route now): 6 passed on head and 6 passed on 44a92158d.
- Area suites on head: build_transform_hash + gh1040 + gh1748 handoff 114
  passed; gh1590, gh891, gh1039, gh1292, gh866, gh1146, parallel_waves,
  failure_is_not_absence, gh920, gh968, gh803, dvc_caching, label_selection,
  gh1288 (3 files), gh1748 snapshot, gh1066, gh1091: 1204 passed, 10 skipped.

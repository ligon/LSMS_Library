# Prior-Art Ledger — sweep-cache-20261220 (GH #1069, G9 Q2, #2079, #1931)

> Lane: cache-mechanism owner ("Sue (cache owner)").  Branch
> `sweep/cache-20261220`, base `04325397a`.  Inherits `STANDING.md`, the
> `CLAUDE.md` sections "Cache Behavior", "`make` is not a judge" (#866),
> "`countries_root()` is READ-ONLY" (#803) and the #479 / #809 bullets.

**Search tier used:** ripgrep+git floor.  The gitnexus MCP server did not
connect this session (CONNECTION_CLOSED); every blast radius below comes from
`rg`/`grep` sweeps and from closure walks run on the node, and says so.

## §1 Task, restated

1. **#1069 (ruling R12 a; 2026-12-20 conditional for `_dvc_cache_path`).**  Six
   cache-mechanism callables sit inside every table's build fingerprint
   (`build_transforms_fingerprint`), so a no-op edit to any one moves every
   L2-country and L2-wave key.  List them in
   `_build_registry._EXCLUDED_CALLABLES`, each with a reason.  The sixth,
   `local_tools._dvc_cache_path`, only if a test pins its sidecar precedence
   for every source the corpus declares.
2. **G9 Q2 (DECISIONS.org, 2026-12-20).**  The reviewed Make digest constants
   (`_MALI_CROP_MAKE_DIGEST`, `_MALI_CROP_MAKE_SCRIPT_DIGESTS`,
   `_ETHIOPIA_CROP_MAKE_DIGEST`, `_ETHIOPIA_CROP_MAKE_SCRIPT_DIGESTS`,
   `_MALAWI_CLUSTER_EMPTY_MAKE_DIGEST`, and any others) leave the all-table
   fingerprint; per constant, either a plain `_EXCLUDED_CONSTANTS` entry or a
   fold into its owner's `Country._table_cache_hash`.
3. **#2079 (general guard, ruled 2026-12-20).**  A direct Wave read can serve a
   hashless script-path wave parquet written before an upgrade.
4. **#1931.**  Uganda `plot_features` direct Wave reuse of a hashless artefact:
   verify whether item 3 closes it.

## §2 Existing machinery (this task's area)

| symbol | path:line (base) | what it does | tested? | reuse / extend / new |
|--------|------------------|--------------|---------|----------------------|
| `_EXCLUDED_CALLABLES` | `_build_registry.py:119` | names left out of the closure walk (recursion only) | `tests/test_build_transform_hash.py` | extend |
| `_EXCLUDED_CONSTANTS` | `_build_registry.py:492` | bare constant names never serialised | same | extend (G9) |
| `explicit_build_dependency_fingerprint` | `_build_registry.py:759` | hash one selected root for its owner only | #2037 precedent (lane branch) | not needed: G9 folds values |
| `_gate_probe_hashes`, `_probe_edit`, `_gate_fn` | `tests/test_build_transform_hash.py:870,886,946` | no-op source probe over btf + ~35 table keys | yes (#908, #1040) | reuse |
| `_dvc_cache_path` | `local_tools.py:889` | sidecar -> L1 blob, cwd candidate then `_COUNTRIES_DIR` | none before this lane | pin (new test) |
| `source_fingerprint` | `local_tools.py:3906` | sidecar bytes of `normpath(wave/Data/<fn>)` | yes | reuse (spied) |
| `_country_script_dvc_hash_parts` | `country.py:1879` | `csrc:` sidecars of a country table script | #1288 tests | reuse |
| `_DECLARED_*_SOURCES` guard | e.g. `Nigeria/2010-11/_/nonfood_expenditures.py:28` | a countries-root read spelling checked against `../Data/` declarations (GH #1288) | script asserts | relied on |

## §3 Definitions & conventions in force

- Build fingerprint, `_EXCLUDED_CALLABLES` semantics: CLAUDE.md "Cache Behavior"
  (#908 / #1040 read gates excluded by the same mechanism).
- A no-op probe = append `_redteam_probe = 1` to `inspect.getsource` of the
  target (`_probe_edit`); a constant probe = change its value.

## §4 Invariants & assumptions

- Excluding a callable drops it from RECURSION, so any callee reached only
  through it leaves the fingerprint too.  Checked by a closure diff (§7.1).
- `_EXCLUDED_CONSTANTS` matches bare names in every module.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| #1069 probe test | reuse `_gate_probe_hashes` / `_probe_edit` | same shape as #908 / #1040 |
| precedence evidence | new test, real function + spy on the opened sidecar | no existing test touches `_dvc_cache_path` |

## §6 Open questions for the human

(filled per item below)

## §7 Item records

### §7.1 GH #1069 — six cache-mechanism callables

**Reconciled.**  Issue body (R12 a, R9 a), 0 comments.  `_rebuild_failure_error`
was already excluded by #1894 and is not redone.  The 2026-12-20 ruling makes
`_dvc_cache_path` conditional on a precedence test; it is excluded because the
test below could be written and passes on the whole corpus.

**Idiosyncrasy relied on (named, as the common rules require).**  Nigeria's
`nonfood_expenditures` wave scripts (2010-11, 2012-13, 2015-16, 2018-19; both
visits of each folder) READ their sources by a countries-root spelling,
`get_dataframe('Nigeria/2010-11/Data/sect11a_harvestw1.csv')` from cwd
`<wave>/_`, so `_dvc_cache_path` selects its SECOND candidate
(`_COUNTRIES_DIR / fn`).  `Wave._input_hash` anchors that literal under
`<wave>/Data/` and records `missing:` for it; the same sidecar reaches the hash
only through the script's `_DECLARED_NONFOOD_SOURCES` `../Data/` declaration,
which the script itself checks against `files` (the GH #1288 guarded-declaration
pattern).  Without that guard the precedence test fails for 70 spellings.
Malawi's `read_module_d_columns` (`malawi.py:1514`) calls `_dvc_cache_path`
directly, always with an absolute path (one candidate), so precedence cannot
matter there.  No country config is edited by this item.

**Closure diff** (node, `cache-1069-census2`, base `04325397a` with the six
injected; whole-corpus `_table_cache_hash` sweep recording every callable the
walk visits):

| walk | names without the six | with | dropped besides the six |
|---|---|---|---|
| the tagged roots | 255 | 249 | none |
| whole-corpus sweep (btf + fwimp + explicit roots) | 425 | 419 | none |

All six are reached without the exclusion (so the pin is not vacuous) and no
content callee (`get_dataframe`, `to_parquet`, `df_data_grabber`, `data_root`)
leaves; `_MECHANISM_ONLY_CALLEES` is pinned empty.

**Precedence census** (`cache-1069-census3`, real `_dvc_cache_path`, a blob
planted for every md5 under a private `_DVC_CACHE_DIR`; criterion: the sidecar
the reader's spelling selects is one the hash records):

| family | spellings checked | agree | none selected | disagree |
|---|---|---|---|---|
| YAML `file:` (3 `grab_data` spellings x 4 cwds) | 9,802 | 9,694 | 108 | 0 |
| wave-script literals, cwd `<wave>/_` | 1,965 | 1,220 | 745 | 0 |
| bare wave-script literals read as `../Data/<ref>` | 813 | 58 | 755 | 0 |
| country table-script literals, cwd `_` | 181 | 57 | 124 | 0 |

"none" = no candidate has a sidecar (the literal names an output parquet, an
`.org`, or a bare name joined dynamically); `_dvc_cache_path` returns `None`
and the read leaves it.  1,954 YAML spellings reach a sidecar through BOTH
candidates; in every one the two are the same file.  So no declared spelling
can tell the order apart, and the order is pinned synthetically.

**Tests.**  `tests/test_gh1069_dvc_cache_path_precedence.py` (37: the sweep per
country, plus the synthetic order test);
`tests/test_build_transform_hash.py::test_cache_mechanism_callables_are_reached_and_excluded`
and `::test_editing_a_cache_mechanism_callable_moves_no_hash` (no-op probe per
callable, positive control `Country._union_waves`); the write-or-hash-only
guard learns the one filesystem `tmp.rename(dst)` in the pre-warm.  Node run
`cache-1069-t2`: 98 passed (both files).

**Mutants** (all caught): M1 swap the two candidates inside `_dvc_cache_path`
-> the order test fails (`cache-1069-m1`); M2 misspell the `_replay_grain_audit`
entry -> the reach/exclude pin fails; M3 anchor country-script `csrc:` at the
country dir instead of the script dir -> the sweep fails (EthiopiaRHS first).
(An earlier M1 run applied to `_ensure_dvc_pulled`'s identical block and
proved nothing; rerun targeted.)

**Hash probe.**  See §8.1.

---
### Phase 3 — verification (fill at task end)

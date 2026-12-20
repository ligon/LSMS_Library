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

**Hash probe** (`scripts-ugr/hashprobe.py`, whole corpus, node steps
`cache-hp-base` at `04325397a` and `cache-hp-1069` at `d70c4622f`):

| kind | base -> `d70c4622f` (one-time move) | no-op in 4 of the six at `d70c4622f` | positive control (no-op in `_normalize_dataframe_index`) |
|---|---|---|---|
| `_table_cache_hash` | 559 / 559 | **0 / 559** | 559 / 559 |
| `Wave._input_hash` | 2,315 / 2,345 (30 `None` both sides) | **0 / 2,345** | 2,315 / 2,345 |
| `build_transforms_fingerprint` | 45 / 45 | **0 / 45** | 45 / 45 |
| `framework_imports_fingerprint` | 21 / 38 | **0 / 38** | 0 / 38 |

The no-op set was `_dvc_cache_path`, `_warm_dvc_cache_for_feature`,
`read_parquet_cache_waves` (local_tools) and `_replay_grain_audit` (country);
the two `Country` methods are covered per callable by the in-suite probe.  The
21 framework fingerprints that move once are the countries whose `_/*.py`
import a `local_tools` callable whose closure reached `_dvc_cache_path`
(through `get_dataframe`).  The one-time move rides the framework re-warm the
rulings already assign to this lane (R9 a); it is the same corpus-wide set any
`get_dataframe` edit moves.

**A test this item broke, found later (`cache-2079-tx`, 2026-12-20).**
`tests/test_missing_codes.py::test_the_country_replays_are_out_of_every_build_fingerprint`
used `_replay_grain_audit` as its non-vacuity witness (a fingerprinted callee
of `_aggregate_wave_data`); excluding it made the assertion false.  It fails at
`0f9dcd51b` as well (`cache-2079-txbase`), so it is this item's, not #2079's.
The file names `_replay_grain_audit` in a string, and an `rg` of the six names
over `tests/` finds it; the run above was chosen too narrowly.  Fixed in its
own commit: the witness is now `_normalize_dataframe_index`, a direct
fingerprinted callee of `_aggregate_wave_data` and the hash probes' positive
control.  Test-only; no hash moves.

### §7.2 G9 Q2 — reviewed Make digests out of the all-table fingerprint

**Ruling.**  DECISIONS.org G9 Q2 (@ligon, 2026-12-20): exclude
`_MALI_CROP_MAKE_DIGEST`, `_MALI_CROP_MAKE_SCRIPT_DIGESTS`,
`_ETHIOPIA_CROP_MAKE_DIGEST`, `_MALAWI_CLUSTER_EMPTY_MAKE_DIGEST` "and any like
them", following #2037.

**Inventory** (`rg` for 64-hex literals and `_MAKE_DIGEST` names in
`lsms_library/*.py`; node step `cache-g9-census` for closure reach and a value
perturbation per constant at base `04325397a`, eight probe countries):

| constant | read by | in the build closure at base | a renewal moved |
|---|---|---|---|
| `_MALI_CROP_MAKE_DIGEST`, `_MALI_CROP_MAKE_SCRIPT_DIGESTS` | `_mali_crop_month_make_ownership` | yes | 7/7 btf, 184/184 tables (each) |
| `_ETHIOPIA_CROP_MAKE_DIGEST`, `_ETHIOPIA_CROP_MAKE_SCRIPT_DIGESTS` | `_ethiopia_crop_month_make_ownership` | yes | 7/7, 184/184 (each) |
| `_MALAWI_CLUSTER_EMPTY_MAKE_DIGEST` | `Country._reviewed_cluster_empty_without_builder` | yes | 7/7, 184/184 |
| `_NIGER_CROP_MAKE_DIGEST` | `_build_wave_script_target` (excluded) | no | 0/7, 0/184 |
| Nigeria literals inline in `_nigeria_w5_date_shape_owner` | itself | yes | handled by #2037 on `sweep/nigeria-niger-20261220` (callable excluded, folded into its owner) |
| Nigeria literals inline in `Country._nigeria_w5_nonfood_answer` | itself | no | 0 |

No other module holds a reviewed digest.  (The `_ETHIOPIA_..._SCRIPT_DIGESTS`
dict is the fifth name the ruling's "any like them" covers; `_NIGER_...` is
listed too, as a belt, though it moves nothing today.)

**Plain exclusion or fold-back, decided per constant.**  The question is
whether the value decides which bytes are BUILT.  None does:

- Mali / Ethiopia: the digests only admit the strict prepared crop Make route
  (`LSMS_DATE_STRICT` + `LSMS_BUILD_BACKEND=make`).  A mismatch returns `None`
  and the caller raises `DatetimeParseError`; a match runs the same Makefile
  and scripts.  The bytes built are those of the Makefile and the scripts,
  which the owner key already hashes (`cmake=` in `_table_cache_hash`, the
  wave `script:` parts), and the prepared-receipt marker
  (`_mali_crop_month_make_stamp`) is a hash of the dates, not of the digests.
- Malawi: the digest decides whether `_select_ordinary_wave_columns` serves a
  reviewed-empty 2024-25 `cluster_features` slice with five columns.  That
  runs at SERVE time on the cold build (after the write) and on every warm read
  (`country.py` ~6895, ~10246); the parquet's bytes do not depend on it.
  `Malawi/_/CONTENTS.org` records the consequence of a stale digest (0 rows
  served where the cold read raises); that is a served-shape effect on both
  paths, not a cache-key effect.
- Niger: relays a cold month error; in no closure.

So no fold-back is needed: folding a digest into its owner's key would only
re-introduce a renewal re-warm of the owner while the Makefile edit that
forces the renewal already moves it.  Plain `_EXCLUDED_CONSTANTS` entries.

**Tests** (`tests/test_build_transform_hash.py::
test_renewing_a_reviewed_make_digest_moves_no_hash`): renewing each of the six
moves no `build_transforms_fingerprint` (all-table, `crop_production`,
`cluster_features`, `sample`), no `_table_cache_hash` of its owner or of
`sample`, no `Wave._input_hash` of the owner's waves, and no
`framework_imports_fingerprint` of the four owner countries.  Two controls:
with its name lifted out of `_EXCLUDED_CONSTANTS` each of the five reached
ones moves btf again (the pin is not vacuous), and each Makefile a digest pins
IS in its owner's key (`cmake=`), so the edit that forces a renewal still
invalidates the owner.  Node step `cache-g9-t1` on `d70c4622f` + the patch:
123 passed (`test_build_transform_hash.py` and the five Make-digest / month
tests: `test_gh1742_malawi_cluster_empty_digest.py`,
`test_gh1045_mali_crop_month_make_scope.py`,
`test_gh1045_ethiopia_crop_month_prepared_make.py`,
`test_gh1742_stock_positive_wrappers.py`,
`test_gh1045_niger_month_receipt_scope.py`).

**Mutants** (both caught): M1 drop `_MALAWI_CLUSTER_EMPTY_MAKE_DIGEST` from
`_EXCLUDED_CONSTANTS` -> the test fails at its membership assertion
(`cache-g9-t1`); M2 the same drop with that assertion removed from the test
copy -> the movement check itself fails, naming 4 btf scopes and the owner
table and wave keys (`cache-hp-g9/mutant2.txt`).

**Hash probe** (whole corpus, node step `cache-hp-g9`):

| kind | `d70c4622f` -> `63cc9a82e` (one-time move) | renewal at `63cc9a82e`: `_MALI_CROP_MAKE_DIGEST` set to the EHCVM-A lane's new value |
|---|---|---|
| `_table_cache_hash` | 559 / 559 | **0 / 559** (the same renewal moved 559 / 559 before) |
| `Wave._input_hash` | 2,315 / 2,345 (30 `None` both sides) | **0 / 2,345** |
| `build_transforms_fingerprint` | 45 / 45 | **0 / 45** |
| `framework_imports_fingerprint` | 0 / 38 | 0 / 38 |

The whole-corpus renewal probe renewed Mali only (its Malawi substitution
looked for a double-quoted literal; the constant is single-quoted, so it did
not apply).  The other five are covered per constant by the in-suite test.
The one-time move rides the same re-warm as #1069 and #2037.

**Prose corrected.**  `Malawi/_/CONTENTS.org` (2026-12-11 entry) said a
renewal "moves every hash in the corpus" and that the constant "is a hash
input"; a dated bracket note now says neither holds since G9 Q2.  CLAUDE.md's
date-parse table said `_replay_grain_audit` was "Not on this list" of excluded
read-side callables; it is now, since #1069 (corrected in the same commit).

---
### Phase 3 — verification (fill at task end)

# Prior-Art Ledger — GH #1730 Nigeria W1 assets `Value` and `Age`

> Per-task ledger. Inherits `STANDING.md` (§0); cites `CLAUDE.md` and
> `lsms_library/data_info.yml` rather than re-copying them.

**Search tier used:** ripgrep + git floor (gitnexus not used). Line anchors as
of `44a92158d`.

## §1 Task, restated
Nigeria `assets` is a YAML-path registered table, index `(t, i, j)`
(`lsms_library/data_info.yml:111`; `Nigeria/_/data_scheme.yml:169-258`),
served once per wave under the post-planting quarter (GH #1562). W1
(folder `2010-11`, `t = 2010Q3`) wires only `Quantity` from the household x
asset grid `sect5_plantingw1` (`s5q1`); a wave-module hook
(`2010-11/_/2010-11.py:assets`) adds `Age` and `Value` as NA columns. The
ruling of 2026-12-01 (issue 1730) wires them from the per-unit roster
`sect5b_plantingw1` (`s5q3` age in years, `s5q4` unit resale amount):

- `Value`: on the 36,301 grid keys whose detail unit count equals the grid
  count and every unit has a recorded `s5q4`, the sum of those amounts. The
  other 2,646 grid keys stay missing. No detail-only key is added, excess
  units are not trimmed, missing prices are not filled.
- `Age`: W2's rule. W2's per-unit rows reach the canonical `(t, i, j)`
  collapse, which keeps one unit's age; a mean is excluded.
- Remove the `2010-11.py` hook (the module and `mapping.py` load in set
  order, `country.py:1685-1693`).

Served W1 rows (38,947) and keys stay unchanged; `Quantity` stays the grid's.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| W2 `assets` `dfs:` block | `Nigeria/2012-13/_/data_info.yml:13-46` | `df_qty` (sect5a grid) + `df_detail` (sect5b per-unit `Age`/`Value`), both pinned `2012Q3`, `merge_on: [i, j]`, `final_index: [t, i, j]`, default `merge_how: outer` | `test_gh1562_coping_build.py:288-297` (pin shape) | **reuse** the declaration shape for W1 |
| `Wave.grab_data` `dfs:` branch | `country.py:2243-2440` | merges sub-frames (`merge_on` = `['t', *merge_on]`, 2265), `merge_how` (2295), `set_index(final_index)` (2408), `derived:`/`drop:` then the table's `df_edit` hook (2296, 2434) | yes (corpus) | reuse |
| `Wave._merge_subframes` | `country.py:1941-2003` | cartesian guard, then `pd.merge(left, right, on, how)` (2003) | yes | reuse; W1 grid is unique on `(t,i,j)`, so no cartesian |
| `merge_how: left` | `country.py:2276-2295`, CLAUDE.md "Gotchas" (`dfs:` bullet) | primary sub-df decides which rows exist | yes (Ethiopia 2013-14) | **reuse**: the grid decides W1's keys, so the 180 detail-only keys are not added |
| `Wave.formatting_functions` | `country.py:1685-1693` | loads `{wave_folder}.py` and `mapping.py` in SET order into one dict; a function named after a table is that table's `df_edit` hook | yes | the hazard the ruling names; resolved by leaving `assets` in ONE module |
| `_normalize_dataframe_index` (Site 1) | `country.py:10728-10960`; called per wave in `build_wave` stage 2, `country.py:6878` | audits the duplicate `(t,i,j)` collapse (re-audit excludes reconciled `Value`), SELECTS `most_complete_row` excluding `Value` (10910-10919), SUMS `Value` with `sum(min_count=1)` (10951) | `tests/test_assets_additive.py`, `tests/test_gh323_grain_contract.py` | **reuse**: this is the code that gives W2 its `Age` and `Value`; W1 per-unit rows go through it unchanged |
| `most_complete_row` | `country.py:10652-10725` | per group, the row with most non-NA cells over non-excluded columns (10697), ties on original order (10709-10716) | `test_gh323_grain_contract.py:227` | reuse (the Age selector) |
| `_ADDITIVE_MEASURE_COLUMNS['assets'] = ('Value',)` | `feature.py:663-666` | the additive policy both collapse sites read | `test_assets_additive.py:47-115` | reuse |
| `feature._collapse_duplicate_index` | `feature.py:728-825` | Feature-side twin; a no-op on Country's unique output | `test_assets_additive.py` | unchanged |
| `apply_derived` / `_DERIVED_TRANSFORMERS` | `build_transforms.py:315-317, 356` | the only YAML transformer is `coalesce_coord_bin` | yes | **not usable**: nothing in YAML can test "detail units == grid count and all priced" per key; adding a core transformer would move every table's fingerprint (`@build_transform()` untagged) |
| W1 hook `assets` | `2010-11/_/2010-11.py:11-38` | adds NA `Age`/`Value` | `test_gh1562_coping_build.py:390-397` | **remove** (ruling); its job (columns on an empty 2011Q1 answer) is done by the `dfs:` merge's columns, as for W2's 2013Q1 |
| W1 `mapping.py` | `2010-11/_/mapping.py:1-22` | W1 food derivation helpers; header forbids callables named after a table "or column" (accidental hooks) | `tests/test_derivations.py` (drift) | **extend**: one deliberate `assets` hook, documented in the header |
| W2 `mapping.py:individual_education` | `2012-13/_/mapping.py:34` | precedent: a Nigeria wave's table hook lives in `mapping.py` | yes | style followed |
| grain helpers called from `mapping.py` | `tests/test_gh323_explicit_reducers.py:1-13` | "a reducer a country invokes EXPLICITLY ... from its own `_/mapping.py`" | yes | the W1 hook reduces nothing; it keeps per-unit rows |

## §3 Definitions & conventions in force
- Canonical `assets` grain `(t, i, j)`: `lsms_library/data_info.yml:111`; Nigeria
  columns `Quantity`, `Age`, `Value` float: `Nigeria/_/data_scheme.yml:255-258`.
- "Age still keeps one unit's value" / "Age is reported, not averaged":
  `Nigeria/_/data_scheme.yml:195, 244-248`; grain contract P2 (served cell is
  an observed value or NA): `tests/test_gh323_grain_contract.py:14-17`.
- Core SELECTS the most complete observed row; it does not compose one
  (GH #871): CLAUDE.md "Grain Collapse"; `country.py:10652-10690`.
- Value is summed per item (PR #629), `min_count=1` so an all-NA group is NA,
  not 0: `country.py:10922-10951`.
- The 2010Q3 post-planting pin (GH #1562): `2010-11/_/data_info.yml:13-17`;
  pinned per sub-frame as in W2 (`2012-13/_/data_info.yml:14-15`).
- Zero is a recorded price (84 W1 detail lines); no numeric sentinel in the
  release: issue 1730, November 25 comparison.

## §4 Invariants & assumptions
- **What W2 serves, from the code path.** After the outer merge each W2 key
  has one row per `sect5b` unit, `Quantity` repeated from the grid. At Site 1
  `Value` is excluded from the selection score (`country.py:10910`), so the
  served `Age` is that of the first row, in merged order, with the most
  non-NA cells among `Quantity, Age`. `Quantity` is constant within a key, so
  this is **the first unit that reports an age**. Merged order within a key is
  the `sect5b` file order. Measured on the held W2 files and the served base
  frame: `item_seq` increases in file order in every W2 detail key; served
  W2 `Age` equals "first non-NA `s5q3` by `item_seq`" on all 39,678 detail
  keys and "`item_seq == 1`'s `s5q3`" on all but 2 (`100126`/TV Set and
  `310004`/Bed, whose unit 1 has no age; unit 2's is served). It is neither
  "unit 1 by `item_seq`" nor "the first row after the merge" when they differ.
- **W2 serves Age on count-mismatch keys.** 4,427 W2 detail keys whose unit
  count differs from the grid's carry a served `Age`; W2's rule has no
  count condition. W2 has no detail-only keys (its grid lists every item).
- **W1 sources.** Grid: 38,947 rows, unique on `(hhid, item_cd)`, `s5q1` a
  positive integer everywhere. Detail: 56,816 rows, unique on
  `(hhid, item_cd, item_number)`, `item_number` contiguous `1..n` and
  increasing in file order in all 37,381 detail keys. Both files decode
  `item_cd` with the same 32-code label map (so the merge keys agree).
  Key classes reproduce the November 25 audit exactly: 1,746 grid-only,
  180 detail-only, 37,201 matched = 36,434 exact + 203 deficit + 564 excess;
  36,301 exact and fully priced. 49 matched keys have no age on unit 1.
- The W1 `dfs:` frame reaching the hook is per unit and non-unique on
  `(t, i, j)`; the hook must leave it so (Site 1 audits and collapses), must
  drop the helper column before Site 1 (or it would be served and would make
  every multi-unit key "disagree"), and must not reduce.
- Site 1 audits per column: a W1 key whose units disagree on `Age` is
  reported destroyed, as W2's are (`country.py:10863-10898`). A new W1
  `GrainCollapseWarning` is the expected, honest consequence of the ruling's
  rule, not a regression.
- An empty `2011Q1` answer must still carry `Quantity`, `Age`, `Value`
  (GH #1292 check; `test_gh1562_coping_build.py:409-419`). The merged
  frame's columns survive the `t` filter (`country.py:2591`).
- Editing W1 `data_info.yml`, `mapping.py` or removing `2010-11.py` moves the
  input hash of every table the `2010-11` folder builds, both quarters
  (`country.py:1568-1576`), and so every Nigeria L2-country table hash that
  folds a W1 wave (CLAUDE.md "Derived Values", PR #900 note).  Measured
  (`Wave._input_hash` / `Country._table_cache_hash`, base vs candidate): 48
  of 240 Nigeria wave hashes move (all 24 tables of 2010Q3 and 2011Q1; none
  of the other eight quarters) and 24 of 24 country hashes; the
  `data_scheme.yml` comment adds nothing to either count.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| W1 grid keys, `Quantity` | **reuse** W2's `dfs:` shape with `merge_how: left`, grid primary | grid decides which rows exist: 38,947 keys, no detail-only key; `Quantity` read exactly as today |
| W1 `Value` | **reuse** Site 1's additive sum; **extend** with a W1 hook that blanks `Value` on every unit row of a key that is not exact-count and fully priced | the sum is W2's code; the restriction is the ruling and is not expressible in YAML (§2). Blanked keys sum to NA (`min_count=1`) |
| W1 `Age` rule | **reuse** Site 1's `most_complete_row` on per-unit rows ordered by `item_number` | it IS W2's rule (§4); a hook-side reducer would re-implement it and silence the audit |
| W1 `Age` key scope | **every grid key with detail** (37,201; 37,160 with a reported age), not only exact-count keys | W2 serves Age on 4,427 count-mismatch keys (§4); the ruling restricts only `Value`; a selected unit's age is an observed value whatever the unit count, while a sum over a mismatched unit set is not the key's total |
| unit order | the hook sorts each key's rows by `item_number` | makes "first unit" explicit rather than relying on file order (a no-op on the held file, §4) |
| hook placement | **move** to W1 `mapping.py`; delete `2010-11.py` | the ruling removes the `2010-11.py` hook; one module holding `assets` removes the set-order hazard; W2 keeps its table hooks in `mapping.py` |
| `Derivation` registration | **none** (unchanged) | W2's summed `Value` is the same framework collapse and is not registered; registering assets sums is wider than this ruling (§6) |

## §6 Open questions for the human
- Should the per-item asset `Value` sum (W1 and W2 alike, the framework's
  additive collapse) be registered as a derivation? Not blocking.
- Ages 97-99 occur in both waves (W1: 20 units, W2: 36) and are served as
  recorded in W2; whether they are codes is not asked by this ruling.

---
### Phase 3 — verification (fill at task end)
Measured at `b719ca305` in private empty roots, cold then warm, against
base `44a92158d` built the same way; oracle = the two raw files read
directly, no hook imported.

- W1 `assets` `dfs:` block (`2010-11/_/data_info.yml`) — OK (§2, §5): W2's
  declaration shape; `merge_how: left` serves exactly the 38,947 base keys,
  `Quantity` equal to base and to `s5q1`.
- `mapping.py:assets` — OK (§5): reduces nothing (58,274 per-unit rows
  reach Site 1); `Value` non-NA on exactly the 36,301 exact-count fully
  priced keys and equal to the oracle sum on each (N556,361,810).  Not
  REINVENTION: the sum and the Age selection stay in core
  (`country.py:10919, 10951`); the hook only blanks, orders and drops.
- W1 `Age` — OK (§4): served on 37,160 keys, equal on every key to the
  oracle's first reported age by `item_number` (unit 1's on all but 8);
  the same rule measured for W2 on all 39,678 roster keys.  No mean (§3).
- Site 1 audit — OK (§4): new W1 report, 12,447 destroyed of 58,274 in
  6,178 keys, reproduced independently from the raw files; replayed warm.
  The two W1 `NullReadWarning`s are gone; W2's report is unchanged.
- Other waves — OK: 2012Q3, 2015Q3, 2018Q3 frame-equal to base; Feature
  (`Feature('assets')(['Nigeria'])`) assembles 432,659 rows, non-W1 rows
  equal to base; cold == warm (and == `assume_cache_fresh`, measured on the
  candidate one docstring edit before `b719ca305`, whose frames equal it); a
  cold or warm `assets(waves=['2011Q1'])` answers 0 rows with the three
  columns.
- Removal of `2010-11.py` — OK (§2): one module defines `assets`
  (`tests/test_gh1730_nigeria_w1_assets.py`).

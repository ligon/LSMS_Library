# Prior-Art Ledger — #1737 Senegal 2021-22 `plot_inputs` optional scheme declarations

> Per-task ledger following `.coder/ledger/TEMPLATE.md` and inheriting the repo
> §0 baseline in `.coder/ledger/STANDING.md`. Continues
> `.coder/ledger/1737-senegal-plot-inputs.md` (PR `#2684`, which routed 2021-22
> acquisition units through `ehcvm.served_unit_labels`) and
> `.coder/ledger/1483-senegal-own2021-adapter.md` (which introduced
> `Senegal/_/s16b_2021.py`).

**Search tier used:** ripgrep + git + Python inspection (read-only).

## §1 Task, restated
Declare every optional 2021-22 household `s16b` transport column, gate alias
(`Used`), and `*_unlisted` check column emitted by
`lsms_library/countries/Senegal/_/s16b_2021.py` in
`lsms_library/countries/Senegal/_/data_scheme.yml` (`Data Scheme.plot_inputs`)
with `optional: true` and its canonical type (`int`, `float`, `str`, or `bool`),
following the Burkina Faso `Own2021` `plot_inputs` declaration exemplar
(`lsms_library/countries/Burkina_Faso/_/data_scheme.yml:512-551`). Keep the
lossless raw transport intact (no columns dropped from `s16b_2021.py`; raw
`s16bq09c` stays beside `Value_purchased` per `#2214`; all 7 `*_unlisted`
columns stay nullable `boolean` per `60c4f5e01`; acquisition units stay routed
through `ehcvm.served_unit_labels` per PR `#2684`). Do not declare `Derivation`
in `data_scheme.yml` (it is globally declared in `lsms_library/data_info.yml`
and forbidden in country schemes by `tests/test_derivations.py:363`).

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `RAW_FIELDS`, `ALIASES`, `AMOUNTS`, `s16b_rows`, `s16b_plot_inputs` | `lsms_library/countries/Senegal/_/s16b_2021.py:18-182` | Lossless all-row `s16b` transport (19 raw columns), `Used` alias, 7 nullable `boolean` `*_unlisted` flags (`60c4f5e01`), and guarded `q02==1` projection | `tests/test_senegal_1483_s16b.py`, `tests/test_gh1737_senegal_input_units.py` | reuse (no edit) |
| `build` | `lsms_library/countries/Senegal/2021-22/_/plot_inputs.py:19-45` | Wave driver applying `#2214`, `#2343`, and `ehcvm.served_unit_labels` (`#2684`) | `tests/test_gh1737_senegal_input_units.py` | reuse (no edit) |
| `plot_inputs` scheme block | `lsms_library/countries/Senegal/_/data_scheme.yml:248-288` | Declares index `(t, i, input, crop, u)` + 10 columns (3 required, 7 optional) | `tests/test_senegal_1483_s16b.py:623`, `tests/test_gh1500_senegal_missing_food_unit.py:359` | extend (add 27 `optional: true` columns) |
| `Burkina_Faso` `Own2021` `plot_inputs` scheme | `lsms_library/countries/Burkina_Faso/_/data_scheme.yml:512-551` | Declares 14 raw `s16b` transport columns (`grappe`, `menage`, `vague`, `s16bq01`..`s16bq09c`) as `optional: true` | `tests/test_schema_consistency.py` | reuse pattern |
| `_required_scheme_columns` / `_optional_scheme_columns` | `lsms_library/country.py:2271-2298` | Single source of truth separating required vs `optional: true` columns in `data_scheme.yml` | `tests/test_schema_consistency.py` | reuse |
| `_enforce_declared_dtypes` | `lsms_library/country.py:14054-14098` | Enforces string/list `data_scheme.yml` types; passes extended `{type, optional}` dicts through without altering physical transport dtypes | core tests | reuse |
| `_load_scheme`, `_check_declared_columns`, `_check_dtype_consistency`, `_check_no_all_null_columns` | `lsms_library/diagnostics.py:194-465` | Reads `{type, optional: true}` entries, skips optional columns in all-null / absent checks, and grades runtime dtypes against declared types | diagnostics / audit tests | reuse |
| `_load_global_columns` | `lsms_library/feature.py` + `lsms_library/data_info.yml` | Supplies global optional `Derivation` column; country `data_scheme.yml` must not declare `Derivation` | `tests/test_derivations.py:363` | reuse |

## §3 Definitions & conventions in force
- **Canonical schema & `plot_inputs` index**: `lsms_library/data_info.yml:252-277`, `STANDING.md §3`. Senegal household grain `(t, i, input, crop, u)` aligns in `Feature('plot_inputs')` via `crop -> j`, `plot_id='Farm-level'`, `season='unknown_season'`, `input_obs='unresolved_observation'`.
- **Senegal `s16b_2021.py` column inventory**: `Senegal/_/CONTENTS.org:2349-2355` explicitly reconciles the historical "26 columns" count: 19 raw source columns (`RAW_FIELDS`) + 7 `*_unlisted` check columns = 26, plus `Used` (the `s16bq02` boolean alias) = **27** undeclared served columns; `Derivation` has a global declaration (total 10 declared + 27 newly declared + 1 global = 38 served columns).
- **Burkina Faso `Own2021` precedent**: `Burkina_Faso/_/data_scheme.yml:512-551` declares integer codes (`grappe`, `menage`, `vague`, `s16bq01`, `s16bq02`, `s16bq03b`, `s16bq05`, `s16bq07b`, `s16bq08`, `s16bq09b`, `s16bq09c`) as `int` and continuous quantities (`s16bq03a`, `s16bq07a`, `s16bq09a`) as `float`, all with `optional: true`. Senegal's 5 extra raw columns are `s16bq03b_autre`, `s16bq04_autre`, `s16bq06_autre` (`str`) and `s16bq04`, `s16bq06` (`int`); `Used` and the 7 `*_unlisted` flags are `bool`.
- **Raw transport preservation**: `Senegal/_/CONTENTS.org:1320-1365`, `1435-1450`, `2010-2016`, `2349-2356`: raw `s16b` fields (including `s16bq09c` alongside `Value_purchased`) and `*_unlisted` checks stay intact for `#2214` / `#2343` evidence paths.

## §4 Invariants & assumptions
- `STANDING.md §4`: sanctioned IO only (`Country`, `Feature`, `get_dataframe`, `to_parquet`); no in-tree `.parquet` artifacts; no hardcoded cache-hash hex strings in tests.
- **No `Derivation` in `data_scheme.yml`**: enforced by `tests/test_derivations.py:363` (`test_nothing_in_a_data_scheme_names_a_derivation`).
- **2018-19 all-null absence must remain silent**: all 27 new columns are absent in `2018-19` and all-NA in the 2018-19 slice of `Country('Senegal').plot_inputs()`; marking every one `optional: true` prevents `NullReadWarning` / Site B / `diagnostics._check_no_all_null_columns` failures on 2018-19.
- **Nullable `boolean` preservation**: all 7 `*_unlisted` columns and `Used` stay pandas `boolean` (`BooleanDtype`) across both single-wave and two-wave `Country` and `Feature` reads (zero stringified `'False'`, per `60c4f5e01`).
- **Whole-file country cache-hash scope**: `Country._table_cache_hash` hashes `Senegal/_/data_scheme.yml` as a whole file (`Senegal/_/CONTENTS.org:630-634`), so editing it moves all Senegal `Country._table_cache_hash` values and leaves every other country's hashes and every wave's `_input_hash` unchanged (re-verify empirically).
- **Pre-existing exact-pin test guards updated in-branch**:
  - `tests/test_senegal_1483_s16b.py:631-656` (`test_actual_source_discovery_and_optional_registry_preserve_old_contract`) pops all 34 optional `plot_inputs` columns (7 prior + 27 `#1737` `s16b_2021` columns) with `{'type': kind, 'optional': True}` and preserves the exact 3-required-column core contract assertion.
  - `tests/test_gh1500_senegal_missing_food_unit.py:366-416` (`test_live_yaml_and_2021_binding_remain_source_exact`) strips the exact `#1737` insertion block alongside `#2210`'s `Unit_sold` block before SHA-256 verification (zero new 64-hex literals added), proving every other byte of `Senegal/_/data_scheme.yml` is byte-identical to `6fd00d3d...`.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| `Senegal/_/data_scheme.yml` `plot_inputs` optional column block | extend | Follows `Burkina_Faso/_/data_scheme.yml:512-551` directly; covers all 27 undeclared `s16b_2021.py` columns (`19` raw + `Used` + `7` `*_unlisted`) with `optional: true` |
| `s16b_2021.py` / `2021-22/_/plot_inputs.py` | reuse unchanged | Lossless transport, nullable `boolean` checks (`60c4f5e01`), `#2214` / `#2343`, and `served_unit_labels` (`#2684`) already landed |
| `tests/test_gh1737_senegal_plot_inputs_scheme.py` | new | Offline synthetic schema-vs-`s16b_2021` parity + `@pytest.mark.requires_s3` held-data `Country`/`Feature` parity and 0-undeclared-column verification |
| `tests/test_senegal_1483_s16b.py`, `tests/test_gh1500_senegal_missing_food_unit.py` | extend | Update exact-pin guards on `Senegal/_/data_scheme.yml` to verify all 34 optional `plot_inputs` columns and exact insertion-stripped byte identity |

## §6 Open questions for the human
- None.

---
### Phase 3 — verification (fill at task end)
- `Senegal/_/data_scheme.yml` (`plot_inputs`) — `OK (anchored on §1, §2, §3, §4)`: declares all 27 previously undeclared `s16b_2021.py` columns (19 `RAW_FIELDS` + `Used` + 7 `*_unlisted` checks) as `optional: true` with exact canonical types matching `Burkina_Faso/_/data_scheme.yml:512-551` on all 14 shared raw fields, omits globally declared `Derivation`, leaves all 3 required columns and 7 prior optional columns unchanged, and moves only Senegal's 25 `Country._table_cache_hash` values (0 of 37 other countries; 0 of 37 Senegal wave `_input_hash` values).
- `tests/test_gh1737_senegal_plot_inputs_scheme.py` — `OK (anchored on §2, §4, §5)`: 4 offline + 3 `@pytest.mark.requires_s3` held-data tests (`7 passed, 3 skipped` under standard `conftest`; `10 passed` with `tests/test_gh1737_senegal_input_units.py` under `--noconftest` against held Senegal data), verifying 0 undeclared columns (excluding `Derivation`), exact `Country` vs `Feature('plot_inputs')(['Senegal'])` dtype/value parity, nullable `boolean` on `Used` and all 7 `*_unlisted` flags, 0 `NullReadWarning` on `2018-19`/`2021-22`/all waves, passing `diagnostics` checks, and `_BUILD_TRANSFORMS` closure coupling.
- Pre-existing exact-pin tests (`tests/test_senegal_1483_s16b.py`, `tests/test_gh1500_senegal_missing_food_unit.py`) — `OK (anchored on §4, §5)`: updated in-branch with zero new 64-hex literals; full offline verification across `test_gh1737_senegal_plot_inputs_scheme.py`, `test_senegal_1483_s16b.py`, and `test_gh1500_senegal_missing_food_unit.py` plus `scripts/api_surface_audit.py --strict` passes 100%.

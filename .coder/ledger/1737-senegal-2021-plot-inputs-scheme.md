# Prior-Art Ledger — #1737 Senegal 2021-22 `plot_inputs` optional scheme declarations

> Per-task ledger following `.coder/ledger/TEMPLATE.md` and inheriting the repo
> §0 baseline in `.coder/ledger/STANDING.md`. Continues
> `.coder/ledger/1737-senegal-plot-inputs.md` (PR `#2684`, which routed 2021-22
> acquisition units through `ehcvm.served_unit_labels`) and
> `.coder/ledger/1483-senegal-own2021-adapter.md` (which introduced
> `Senegal/_/s16b_2021.py`).

**Search tier used:** ripgrep, Git and Python inspection, including the #1742 cache paths.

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
Verify both the standalone 2018-19 producer and the earlier rows of a
combined read. Keep the producer, unit mappings and earlier declarations intact.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `RAW_FIELDS`, `ALIASES`, `AMOUNTS`, `s16b_rows`, `s16b_plot_inputs` | `lsms_library/countries/Senegal/_/s16b_2021.py:18-182` | Lossless all-row `s16b` transport (19 raw columns), `Used` alias, 7 nullable `boolean` `*_unlisted` flags (`60c4f5e01`), and guarded `q02==1` projection | `tests/test_senegal_1483_s16b.py`, `tests/test_gh1737_senegal_input_units.py` | reuse (no edit) |
| `build` | `lsms_library/countries/Senegal/2021-22/_/plot_inputs.py:19-45` | Wave driver applying `#2214`, `#2343`, and `ehcvm.served_unit_labels` (`#2684`) | `tests/test_gh1737_senegal_input_units.py` | reuse (no edit) |
| `plot_inputs` scheme block | `lsms_library/countries/Senegal/_/data_scheme.yml:246-318` | Originally declared index `(t, i, input, crop, u)` + 10 columns (3 required, 7 optional) | `tests/test_senegal_1483_s16b.py:623`, `tests/test_gh1500_senegal_missing_food_unit.py:359` | extend (add 27 `optional: true` columns) |
| `Burkina_Faso` `Own2021` `plot_inputs` scheme | `lsms_library/countries/Burkina_Faso/_/data_scheme.yml:512-551` | Declares 14 raw `s16b` transport columns (`grappe`, `menage`, `vague`, `s16bq01`..`s16bq09c`) as `optional: true` | `tests/test_schema_consistency.py` | reuse pattern |
| `_required_scheme_columns` / `_optional_scheme_columns` | `lsms_library/country.py:2271-2298` | Single source of truth separating required vs `optional: true` columns in `data_scheme.yml` | `tests/test_schema_consistency.py` | reuse |
| `_enforce_declared_dtypes` | `lsms_library/country.py:14054-14098` | Enforces string/list `data_scheme.yml` types; passes extended `{type, optional}` dicts through without altering physical transport dtypes | core tests | reuse |
| `_load_scheme`, `_check_declared_columns`, `_check_dtype_consistency`, `_check_no_all_null_columns` | `lsms_library/diagnostics.py:194-465` | Reads `{type, optional: true}` entries, skips optional columns in all-null / absent checks, and grades runtime dtypes against declared types | diagnostics / audit tests | reuse |
| `_load_global_columns` | `lsms_library/feature.py` + `lsms_library/data_info.yml` | Supplies global optional `Derivation` column; country `data_scheme.yml` must not declare `Derivation` | `tests/test_derivations.py:363` | reuse |
| `_read_l2_country_cache`, `_select_ordinary_wave_columns`, `_serve_absent_required` | `lsms_library/country.py:7397,8134,6914` | Reuse the selected producers’ column evidence where available. Missing optional columns stay absent under #1742. | `tests/test_gh1742_ordered_column_receipt.py`, `tests/test_required_column_absent.py` | reuse |
| `_finish_plot_inputs`, `stamp_s16b` | `Senegal/2018-19/_/plot_inputs.py:114–202` | Eight original measures and acquisition fields plus the global provenance field. | `tests/test_gh1737_senegal_plot_inputs_scheme.py` | reuse |
| `_harmonize_country_frame` | `lsms_library/feature.py:1110–1179` | Only populated countries contribute to the union. All-null optional fields may disappear before assembly. | `tests/test_gh1737_senegal_input_units.py` | reuse |

## §3 Definitions & conventions in force
- **Canonical schema & `plot_inputs` index**: `lsms_library/data_info.yml:252-277`, `STANDING.md §3`. Senegal household grain `(t, i, input, crop, u)` aligns in `Feature('plot_inputs')` via `crop -> j`, `plot_id='Farm-level'`, `season='unknown_season'`, `input_obs='unresolved_observation'`.
- **Senegal `s16b_2021.py` column inventory**: `Senegal/_/CONTENTS.org:2319-2326` explicitly reconciles the historical "26 columns" count: 19 raw source columns (`RAW_FIELDS`) + 7 `*_unlisted` check columns = 26, plus `Used` (the `s16bq02` boolean alias) = **27** undeclared served columns; `Derivation` has a global declaration (total 10 declared + 27 newly declared + 1 global = 38 served columns).
- **Burkina Faso `Own2021` precedent**: `Burkina_Faso/_/data_scheme.yml:512-551` declares integer codes (`grappe`, `menage`, `vague`, `s16bq01`, `s16bq02`, `s16bq03b`, `s16bq05`, `s16bq07b`, `s16bq08`, `s16bq09b`, `s16bq09c`) as `int` and continuous quantities (`s16bq03a`, `s16bq07a`, `s16bq09a`) as `float`, all with `optional: true`. Senegal's 5 extra raw columns are `s16bq03b_autre`, `s16bq04_autre`, `s16bq06_autre` (`str`) and `s16bq04`, `s16bq06` (`int`); `Used` and the 7 `*_unlisted` flags are `bool`.
- **Raw transport preservation**: `Senegal/_/CONTENTS.org:1320-1365`, `1435-1450`, `2010-2016`, `2319-2326`: raw `s16b` fields (including `s16bq09c` alongside `Value_purchased`) and `*_unlisted` checks stay intact for `#2214` / `#2343` evidence paths.
- The 2018-19 projection omits `Input_native` and `input_code_native` as well as the 27 new fields. “The 2018-19 roster does not have these fields. Keep the earlier wave's values missing when combining the waves.” (`Senegal/_/CONTENTS.org:1440–1443`, on the seven flags.)

## §4 Invariants & assumptions
- `STANDING.md §4`: sanctioned IO only (`Country`, `Feature`, `get_dataframe`, `to_parquet`); no in-tree `.parquet` artifacts; no hardcoded cache-hash hex strings in tests.
- **No `Derivation` in `data_scheme.yml`**: enforced by `tests/test_derivations.py:363` (`test_nothing_in_a_data_scheme_names_a_derivation`).
- **2018-19 all-null absence must remain silent**: the 2018-19 producer serves nine columns. A subset of a wider cache can retain the full union, with all 29 later-only columns missing on every earlier row. Require exactly these two alternatives on ordinary subsets, nine columns on an isolated 2018-19 build, and 38 on 2021-22 and combined reads. Check `NullReadWarning` and diagnostics independently.
- **Nullable `boolean` preservation**: all 7 `*_unlisted` columns and `Used` stay pandas `boolean` (`BooleanDtype`) where present. All eight must have complete values on 2021-22. The adapter supplies this dtype (per `60c4f5e01`). Schema `bool` and numeric compatibility checks do not force physical storage types.
- **Cache cost.** `Country._own_table_cache_hash` includes the complete country scheme (`country.py:7105–7113`). The script launch key also includes it (`_script_wave_key`, lines 15450–15468), even though `Wave._input_hash` omits it. A scheme edit therefore affects other Senegal tables and script stamps. The verification changes touch only tests and this ledger.
- **Pre-existing exact-pin test guards updated in-branch**:
  - `tests/test_senegal_1483_s16b.py:631-656` (`test_actual_source_discovery_and_optional_registry_preserve_old_contract`) pops all 34 optional `plot_inputs` columns (7 prior + 27 `#1737` `s16b_2021` columns) with `{'type': kind, 'optional': True}` and preserves the exact 3-required-column core contract assertion.
  - `tests/test_gh1500_senegal_missing_food_unit.py:366-416` (`test_live_yaml_and_2021_binding_remain_source_exact`) strips the exact `#1737` insertion block alongside `#2210`'s `Unit_sold` block before SHA-256 verification (zero new 64-hex literals added), proving every other byte of `Senegal/_/data_scheme.yml` is byte-identical to `6fd00d3d...`.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| `Senegal/_/data_scheme.yml` `plot_inputs` optional column block | extend | Follows `Burkina_Faso/_/data_scheme.yml:512-551` directly; covers all 27 undeclared `s16b_2021.py` columns (`19` raw + `Used` + `7` `*_unlisted`) with `optional: true` |
| `s16b_2021.py` / `2021-22/_/plot_inputs.py` | reuse unchanged | Lossless transport, nullable `boolean` checks (`60c4f5e01`), `#2214` / `#2343`, and `served_unit_labels` (`#2684`) already landed |
| `tests/test_gh1737_senegal_plot_inputs_scheme.py` | extend | Reuse the fixture with both producer shapes and check a synthetic two-country union. Keep exact held Senegal comparisons. Suppress row-level diagnostics, including failures. |
| `tests/test_senegal_1483_s16b.py`, `tests/test_gh1500_senegal_missing_food_unit.py` | extend | Update exact-pin guards on `Senegal/_/data_scheme.yml` to verify all 34 optional `plot_inputs` columns and exact insertion-stripped byte identity |

## §6 Open questions for the human
- #1737 permits declaration. Following the Burkina Faso precedent keeps the published transport, including the three free-text fields and household components, available under the existing access controls. No new release of values is authorized. Any removal would need the separate compatibility decision raised in `1737-senegal-plot-inputs.md` §6. The two acquisition cart spellings remain distinct.
- Compare country unions on invented rows only. Check synthetic IDs against the served sample and applied 2021-22 households, without claiming an exhaustive raw-file search. Held diagnostics and failures report field names, check status or aggregates only.

---
### Phase 3 — verification

- **OK (§§1–4).** The scheme declares exactly 37 local columns, plus the global `Derivation` on the combined frame. All 14 fields shared with Burkina Faso agree in type and optionality. #1500 strips only the pinned insertion and #1483 still checks the three required columns. The prior branch's cache census covered 25 Senegal country hashes and 37 wave input hashes. It did not establish unchanged script launch stamps. No cache census was repeated for the test correction.
- **Contradiction corrected (§§3–4).** The first version required all 27 new fields on standalone 2018-19. On the held files that assertion and an unconditional selection failed under `LSMS_NO_CACHE=1`. A first cold ordinary read and both earlier-only no-cache reads served nine columns. A subset after a combined ordinary read served 38, including 29 entirely missing columns. Both shapes carried 9,916 earlier rows. The 9,368 later rows had complete nullable booleans for `Used` and every check. No null-read warnings appeared.
- **OK (§§2–6).** 129 passed and four held tests skipped in the ordinary run of the #1737 scheme and acquisition tests, #1483 adapter, #1500 pin and #1966 fixture checks. All four held tests passed separately on the admitted Senegal projection with ordinary caching and with `LSMS_NO_CACHE=1`. The standalone no-cache test also passed in isolation. Exact Senegal Country and Feature comparisons retain all keys, columns, values and dtypes after alignment. The synthetic Senegal and Burkina Faso test retains both countries and checks the five integer fields widened by the missing rows. A negative test with invented private text exercises mismatches and warning suppression. The strict API surface audit passed.
- **OK (§§3–5).** Each ordinary Country frame passed the 17-check sanity report with warnings only for the extra index level and constant columns. Country joins the sample cluster at read time. Applied-input flags are constant by design, and the wider earlier subset includes entirely missing optional fields. Both ordinary subsets matched their slices of the combined table exactly. Ten invented counterexamples covering nullable gaps and partially present columns were refused.

### Follow-up from independent review

One explicit failure still interpolated a diagnostic message. A generated
sparse dtype or unexpected column name demonstrated the problem. Keep
the three real diagnostic calls and identify the failed check by a
fixed label only. Exercise each failure with an invented message,
including the ordinary pytest failure path that bypasses the exception
handler. The source and survey declarations are unchanged.

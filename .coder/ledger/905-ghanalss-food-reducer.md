# Prior-Art Ledger — GH #905 (`GhanaLSS/_/ghanalss.py::reduce_duplicate_food_rows`)

> Per-task ledger following `.coder/ledger/TEMPLATE.md`, `.coder/ledger/README.md`,
> and inheriting the repo §0 baseline in `.coder/ledger/STANDING.md`.

**Search tier used:** ripgrep + git + Python AST (floor). Base commit `c0d350ba1be25efd90b68addab7e311acbdb084b`.

## §1 Task, restated

Eliminate the per-group Python callback `_sum = lambda s: s.sum(min_count=1)` in
`lsms_library/countries/GhanaLSS/_/ghanalss.py::reduce_duplicate_food_rows`, replacing it
with vectorized pandas `GroupBy` Cython reductions while preserving exact column order,
index/`reset_index()` layout, `dropna=False` and `sort=False` grouping semantics,
all-NA vs recorded-`0.0` preservation, quantity-weighted mean price `sum(q * p) / sum(q)`
with `_pf = first(Price)` fallback when `q` is NA or `0`, carried additive (`_ADDITIVE_MEASURES`)
and non-additive (`first`) columns, non-mutation of input `df`, and `df.attrs` preservation.
Verify offline (synthetic edge cases) and on held GhanaLSS waves (`1987-88` through `2016-17`)
to exact missingness and `<= 4 ULP` against the legacy callback reducer.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `reduce_duplicate_food_rows` | `lsms_library/countries/GhanaLSS/_/ghanalss.py:933-978` | Collapses duplicate food rows on `keys`: `Quantity` and `_ADDITIVE_MEASURES` (`Expenditure`) sum with `min_count=1`; `Price` becomes quantity-weighted mean `sum(q*p)/sum(q)` where `q.notna() & (q != 0)`, else first non-NA `Price`; non-additive carried columns keep `first` | Indirectly via `tests/test_ghanalss_food_maps.py:100` | extend (vectorize in place) |
| `reconcile_after_crosswalk` | `lsms_library/countries/GhanaLSS/_/ghanalss.py:981-1009` | Post-`to_country_food_labels` deduplicator (no-op if index unique; otherwise resets index, calls `reduce_duplicate_food_rows`, restores index and column order, asserts uniqueness) | `tests/test_ghanalss_food_maps.py:100` | reuse unchanged |
| `_ADDITIVE_MEASURES` | `lsms_library/countries/GhanaLSS/_/ghanalss.py:911` | Tuple `('Expenditure',)` naming carried columns that sum instead of `first` | via `reduce_duplicate_food_rows` | reuse unchanged |
| `1998-99/_/food_acquired.py` | `lsms_library/countries/GhanaLSS/1998-99/_/food_acquired.py:151,237` | Calls `reduce_duplicate_food_rows(prod_long, ['i', 'j', 'u', 'visit'])` on Section 8H own production (after explicit `dropna(subset=['u'])`), and `reconcile_after_crosswalk(fa)` after `to_country_food_labels` | GhanaLSS tests | reuse unchanged |
| `1991-92/_/food_acquired.py` | `lsms_library/countries/GhanaLSS/1991-92/_/food_acquired.py:220` | Calls `reconcile_after_crosswalk(fa)` after `to_country_food_labels` | GhanaLSS tests | reuse unchanged |
| `2005-06/_/food_acquired.py` | `lsms_library/countries/GhanaLSS/2005-06/_/food_acquired.py:170-175` | Predating inline weighted-mean reduction on `['i', 'j', 'u', 'visit']` using Cython `'sum'` / `'first'` (already vectorized; explicitly left untouched per docstring) | GhanaLSS tests | reuse unchanged |
| `build_transforms._finalize_canonical_food_acquired` | `lsms_library/build_transforms.py:144-220` | Shared vectorized Cython `groupby[summed].sum(min_count=1)` pattern and `<= 4 ULP` verification contract (`tests/test_gh905_vectorised_min_count_sum.py`) | `tests/test_gh905_vectorised_min_count_sum.py` | reuse pattern (not function; GhanaLSS needs quantity-weighted `Price` and carried columns) |
| `Country._normalize_dataframe_index` / `Wave._input_hash` | `lsms_library/country.py` | Core index collapse (`grouped[...].sum(min_count=1)`) and wave cache fingerprinting (folds `GhanaLSS/_/ghanalss.py`) | core tests | reuse unchanged |

## §3 Definitions & conventions in force

Inherit `STANDING.md §3`, `CLAUDE.md` (derived tables, `sample()`, grain collapse), and `lsms_library/data_info.yml`.

- **Trap 9 (duplicate food rows and `Price`)**: `lsms_library/countries/GhanaLSS/_/CONTENTS.org` lines 3973–4166. `food_acquired` is in `_ADDITIVE_MEASURE_COLUMNS`; leaving duplicate keys to core blanks the summed row's `Price` (ruling Q-2104 (c), 2026-12-20; previously re-derived `Price = Expenditure / Quantity` table-wide). Wave-level duplicates must be reduced inside the wave build via `reduce_duplicate_food_rows`, not with `first()` (GH #323 / #936) and not left to core.
- **Crosswalk many-to-one duplicates**: `lsms_library/countries/GhanaLSS/_/CONTENTS.org` lines 4224–4228. In GLSS3 (`1991-92`) and GLSS4 (`1998-99`), multiple wave food labels (guinea corn and sorghum, `Code_8h` 4 and 7) map to country label `Guinea Corn/Sorghum`, creating duplicate `(t, i, j, u, s, visit)` keys resolved by `reconcile_after_crosswalk`.
- **1998-99 Section 8H duplicates and explicit null-unit drop**: `lsms_library/countries/GhanaLSS/_/CONTENTS.org` lines 4073–4109 and `1998-99/_/food_acquired.py:124-154`. Three `Code_8h` codes map to `Other Meat` (7 duplicate groups, 14 rows; 6 with disagreeing farmgate prices); `Q * P == sum(q * p)` must hold across the merge for the `8h-farmgate` derivation. `1998-99` runs `dropna(subset=['u'])` explicitly before calling `reduce_duplicate_food_rows`, because `reduce_duplicate_food_rows` uses `dropna=False`.
- **`min_count=1` all-NA rule**: `ghanalss.py:962-965`. An all-NA group must remain NA rather than collapsing to `0.0` (which would smuggle empty visit records past downstream `dropna(how='all')`; previously measured as +32,040 phantom rows).

## §4 Invariants & assumptions

Inherit `STANDING.md §4`. Task-specific invariants:

- **Exact output column order**: `[*keys, quantity, *carried, price]` (matching `spec = {quantity, '_qp', '_pf', *carried}` followed by `out[price] = ...` and dropping `['_qp', '_pf']`), with default `RangeIndex` from `reset_index()`.
- **Grouping semantics**: `groupby(keys, sort=False, dropna=False)` — first-seen group order preserved; `NaN` / `pd.NA` key values kept as their own groups.
- **Weighted-mean price & fallback**: `d['_qp'] = pd.to_numeric(d[quantity], errors='coerce') * pd.to_numeric(d[price], errors='coerce')`, then `q = pd.to_numeric(out[quantity], errors='coerce')`, `out[price] = (out['_qp'] / q).where(q.notna() & (q != 0), _pf)`. Note mixed-NA edge case: row 1 `(q=NA, p=10)` + row 2 `(q=2, p=NA)` yields `q=2`, `_qp=NA`, so `q.notna() & (q != 0)` is True and `Price` becomes `NA` (not `_pf=10`).
- **All-NA vs recorded `0.0`**: All-NA `quantity` sums to `NA` and falls back to `_pf`; a group containing `0.0` sums to `0.0` (not NA) and triggers `q == 0 -> _pf`.
- **Non-mutation & `attrs`**: Input `df` is never mutated; `df.attrs` is preserved rather than dropped.
- **Relative import in wave scripts**: Wave scripts import `ghanalss` via `sys.path.append('../../_')` so `LSMS_COUNTRIES_ROOT` is honored (`CONTENTS.org` Trap 6; `1998-99/_/food_acquired.py:33-45`).
- **Cache hash impact**: `Wave._input_hash` folds country-level `_/ghanalss.py`, so changing `ghanalss.py` advances GhanaLSS wave hashes cleanly through the existing content-hash gate without modifying `dvc.lock` or fixtures.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| `reduce_duplicate_food_rows` | extend | Replace `_sum = lambda s: s.sum(min_count=1)` inside the existing named GhanaLSS reducer with vectorized `GroupBy` Cython reductions (`sum(min_count=1)` and `first()`). `_finalize_canonical_food_acquired` cannot replace it because GhanaLSS requires quantity-weighted `Price`, `sort=False`, carried additive/non-additive columns, and custom `keys`/`quantity`/`price` arguments. |
| `reconcile_after_crosswalk` | reuse | Already delegates to `reduce_duplicate_food_rows` and restores index/columns and uniqueness assert. |
| `1991-92` and `1998-99` wave callers | reuse | Already call `reduce_duplicate_food_rows` / `reconcile_after_crosswalk` with exact upstream preprocessing. |

## §6 Open questions for the human

- None. No scientific, schema, or policy change is requested; this is a pure performance vectorization of the existing GhanaLSS reducer.

---
### Phase 3 — verification

- `lsms_library/countries/GhanaLSS/_/ghanalss.py::reduce_duplicate_food_rows` — **OK (anchored on §§1–5)**: replaced `_sum = lambda s: s.sum(min_count=1)` with vectorized Cython `grouped[sum_cols].sum(min_count=1)` and `grouped[[price] + first_cols].first()`, with object-column numeric coercion (`pd.to_numeric`), exact column order (`[*keys, quantity, *carried, price]`), `dropna=False` / `sort=False`, non-mutation of input `df`, and `df.attrs` preservation. Static AST check confirms zero `lambda` nodes in `reduce_duplicate_food_rows`.
- `lsms_library/countries/GhanaLSS/_/ghanalss.py::reconcile_after_crosswalk` — **OK (anchored on §§2–5)**: unchanged; verified both unique-key identity fast path and duplicate-key reduction path with `Derivation` and `Expenditure`.
- `tests/test_gh905_ghanalss_food_reducer.py` — **OK (anchored on §§1–4)**: 19 offline synthetic unit tests + 9 `@pytest.mark.requires_s3` held-data tests covering all 7 GhanaLSS waves (`1987-88` through `2016-17`) and all live call sites (`1991-92`, `1998-99`).
- **Held-data 100%-row live call-site verification**:
  - `1991-92` `reconcile_after_crosswalk`: 682,627 -> 682,547 rows (160 dup rows), `0` NA diffs, `0` ULP (`Quantity`, `Expenditure`, `Price`), `90.729s -> 0.2705s` (**335.4×** speedup; full wave script `105.85s -> 18.20s`).
  - `1998-99` Section 8H `prod_long`: 98,482 -> 98,475 rows (14 dup rows), `0` NA diffs, `0` ULP (`Quantity`, `Price`), `7.652s -> 0.0369s` (**207.2×** speedup).
  - `1998-99` `reconcile_after_crosswalk`: 660,207 -> 660,172 rows (70 dup rows), `0` NA diffs, `0` ULP (`Quantity`, `Expenditure`, `Price`), `80.886s -> 0.3466s` (**233.3×** speedup; full wave script `89.75s -> 5.88s`).
- **All-7-wave cross-visit parity verification** (`keys=['t', 'i', 'j', 'u', 's']`, 4,000-group real slices per wave): `0` NA diffs across all 7 waves; max ULP `0` on 5 waves, `<= 2` ULP on `1998-99` (`Quantity` 1, `Price` 2), `<= 1` ULP on `2016-17` (`Expenditure` 1); `58.0×–76.2×` speedup.
- **Test suites & audits**: `tests/test_gh905_ghanalss_food_reducer.py` 28/28 passed (19 offline + 9 held-data); offline suite (`test_gh905_ghanalss_food_reducer.py`, `test_gh905_foodfast.py`, `test_gh905_spfast.py`, `test_windows_portability.py`, and all GhanaLSS unit tests) passed with 0 failures; `scripts/api_surface_audit.py --strict` exited 0; `find lsms_library/countries -name '*.parquet'` empty.

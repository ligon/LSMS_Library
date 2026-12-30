# Prior-Art Ledger — GH #1700 (`Panama` `2008` `food_acquired` `Price` aggregation)

> Per-task ledger inheriting `.coder/ledger/STANDING.md` (§0 baseline).

**Search tier used:** ripgrep + git floor.

## §1 Task, restated
In `Country('Panama')`, wave `2008`, the `food_acquired` table is built by
`lsms_library/countries/Panama/2008/_/food_acquired.py` (canonical index
`(t, i, j, u, s)`, columns `[Quantity, Expenditure, Price]`, declared
`materialize: make` in `lsms_library/countries/Panama/_/data_scheme.yml`,
concatenated across `1997`, `2003`, `2008` by
`lsms_library/countries/Panama/_/food_acquired.py`).

The raw ENV-08 food module (`Panama/2008/Data/05alimentos.dta`, 49 variables)
elicits purchased quantity (`s11a6a`), unit code (`s11a6b`), and total amount
paid (`s11a6c`), with no elicited unit-price variable. Previously,
`2008/_/food_acquired.py` derived `Price = Expenditure / Quantity` per raw
product row *before* `groupby(['t', 'i', 'j', 'u', 's'], dropna=False)`, then
summed `Quantity` and `Expenditure` (`min_count=1`) and aggregated `Price` with
`_g['Price'].mean()`. Because `producto` codes `81`, `82`, and `83` all decode
to `'otros'` and harmonize to `'Otros'`, multi-row `(t, i, j, u, 'purchased')`
groups received the unweighted mean of row ratios rather than
`Expenditure / Quantity` of the summed group (`8` of `12` multi-row purchased
groups had unequal quantities, differing by `-9.09%` to `+50.77%`).

Fix `Panama/2008/_/food_acquired.py` to sum `['Quantity', 'Expenditure']` with
`min_count=1` first and compute `Price = Expenditure / Quantity` on
`s == 'purchased'` rows *after* groupby (non-finite and non-purchased rows
`NaN`, `float64`), leaving `1997` and `2003` untouched.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `Panama/2008/_/food_acquired.py` | `lsms_library/countries/Panama/2008/_/food_acquired.py` | Builds canonical 2008 `(t, i, j, u, s)` parquet | via Panama food tests + new GH #1700 tests | extend (compute `Price` after groupby; extract pure helpers for offline unit tests) |
| `Panama/_/food_acquired.py` | `lsms_library/countries/Panama/_/food_acquired.py` | Concatenates `1997`, `2003`, `2008` wave parquets into `var/food_acquired.parquet` | via `Country('Panama').food_acquired()` | reuse |
| `Country._FOOD_DERIVED` | `lsms_library/country.py` (per `STANDING.md §2`) | Runtime derivation of `food_prices`, `food_quantities`, `food_expenditures` | `tests/test_food_prices_units_kwarg.py`, `tests/test_currency_denominated_units.py` | reuse |
| `get_dataframe` / `to_parquet` | `lsms_library/local_tools.py` (per `STANDING.md §2`) | Sanctioned source reader and call-stack-redirected cache writer | yes | reuse |
| `Wave._input_hash` / `Country._table_cache_hash` | `lsms_library/country.py` (per `STANDING.md §2`) | Content-hash cache invalidation gates | cache tests | reuse |

## §3 Definitions & conventions in force
- **Canonical `food_acquired` schema**: `lsms_library/data_info.yml` and
  `lsms_library/countries/Panama/_/data_scheme.yml:10-19` — index
  `(t, i, j, u, s)` (no `v`, joined from `sample()` at API time), float columns
  `Quantity`, `Expenditure`, `Price`.
- **`food_prices(units=)`**: per `STANDING.md §3` and
  `tests/test_food_prices_units_kwarg.py` — `unitvalue`/`kgvalue` compute
  `Expenditure / Quantity` (and `/ kg_per_unit`); `unitprice`/`kgprice` read
  the stored `Price` column directly. On Panama (no elicited unit-price column),
  computing `Price` post-groupby restores exact agreement between `kgprice` and
  `kgvalue` and between `unitprice` and `unitvalue` on non-currency, non-unknown
  rows.
- **`Value` vs `value`**: per `lsms_library/countries/Panama/_/CONTENTS.org`
  ("`=Value=` and `=value=` are TWO populations under one lowercased label"),
  library-constructed `u='Value'` sets `Quantity = Expenditure` (yielding
  `Price == 1.0` on purchased rows).
- **Sentinel handling in ENV-08**: per `Panama/_/CONTENTS.org` (GH `#2161`) and
  `2008/_/food_acquired.py`, values `>= 99999` and `0` in `s11a6a`/`s11a6c`/
  `s11a10a` are treated as missing; `999` is preserved.

## §4 Invariants & assumptions
- All repo-wide invariants in `STANDING.md §4` (sanctioned IO, no in-tree
  parquets, no baked-in `v`, pandas 3.0 Copy-on-Write cleanliness).
- Literal source strings `'../Data/05alimentos.dta'` and
  `'../../_/categorical_mapping.org'` must stay literal in
  `2008/_/food_acquired.py` for `scan_script_data_refs` and cache-hash discovery.
- `tests/test_962_unit_sentinel.py` statically scans minted `u` literals across
  all country `*.py` files (`'Value'` is classified; no unclassified literals).
- `1997` and `2003` wave scripts are out of scope for `#1700` (and have `0`
  multi-row `(t, i, j, u, 'purchased')` discrepancies on held data).
- Vectorised `groupby(idx, dropna=False)[['Quantity', 'Expenditure']].sum(min_count=1)`
  preserves GH `#905` all-NaN group and ULP semantics.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| `Quantity` / `Expenditure` summation | reuse | Keep GH `#905` vectorised `sum(min_count=1)` in `2008/_/food_acquired.py` |
| `Price` derivation on `2008` | extend | Move `Expenditure / Quantity` on `s == 'purchased'` after groupby so multi-row keys get ratio of sums |
| Derived `food_prices` / `food_quantities` / `food_expenditures` | reuse | `_FOOD_DERIVED` in `country.py` (§0 baseline) |

## §6 Open questions for the human
- None for `#1700`. (Note: `1997/_/food_acquired.py` and `2003/_/food_acquired.py`
  still compute `Price` before groupby, though neither wave has any duplicate
  `(t, i, j, u, 'purchased')` keys on held data; left untouched per scope.)

---
### Phase 3 — verification (fill at task end)
- `aggregate_food_acquired` (`lsms_library/countries/Panama/2008/_/food_acquired.py`) — `OK (anchored on §1, §3, §4, §5)`: sums `Quantity` and `Expenditure` (`min_count=1`) before computing `Price = Expenditure / Quantity` on `s == 'purchased'` rows; non-finite and non-purchased rows are `NaN` (`float64`).
- `build_food_acquired` / `main` (`lsms_library/countries/Panama/2008/_/food_acquired.py`) — `OK (anchored on §2, §4)`: preserves literal sanctioned I/O paths and bit-identical `Quantity`, `Expenditure`, and index; moves `Price` on exactly the `8` multi-row purchased `Otros` keys in `2008`.

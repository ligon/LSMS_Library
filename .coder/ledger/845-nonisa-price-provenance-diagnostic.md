# Prior-Art Ledger — GH #845 (`food_acquired.Price` Provenance Audit & Read-Time `>90%` Diagnostic Cache-Closure Probe)

> Per-task ledger (copy of `TEMPLATE.md`). Inherits the repo §0 baseline in
> `STANDING.md` — cites `STANDING.md`, `CLAUDE.md`, and `lsms_library/data_info.yml`
> rather than re-copying them.

**Search tier used:** ripgrep + git + Python `ast` / `_build_registry` closure walk (floor).

## §1 Task, restated

For GH `#845`, perform two read-only diagnostic tasks without modifying any existing
`lsms_library/` framework file or country configuration (`0` cache hashes moved):

1. **Item (b) — Empirical `food_acquired.Price` provenance & agreement audit** across
   every wave and acquisition source `s` of `Panama` (`1997`, `2003`, `2008`),
   `GhanaLSS` (`1987-88`..`2016-17`), `Guatemala` (`2000`), and `Serbia` (`2007`),
   matching the `Uganda/_/CONTENTS.org` (`PR #1029` / `#1415` / `#2014`) exemplar:
   trace the raw source variables and wave-script formulas behind `food_acquired.Price`
   (`elicited` vs `stats-office` vs `library-derived`), measure raw-vs-served
   `Price == Expenditure / Quantity` agreement (`rtol=1e-6`, `1e-4`, `1e-2` and
   discrepancy quantiles), explain 100% of every residual, and stage ready-to-paste
   `CONTENTS.org` tables in the evidence directory.
2. **Item (a) — Read-time `>90%` `unitprice`-vs-`unitvalue` diagnostic prototype &
   exact cache-closure probe**: prototype a warn-once read-time diagnostic in an
   unimported module (`lsms_library/_nonisa_price_provenance_audit.py`) and prove
   statically and dynamically via `_build_registry._EXCLUDED_CALLABLES`,
   `_build_registry._BUILD_TRANSFORMS`, and `framework_imports_fingerprint` which
   placement moves `0` of `38` configured countries' Country/Wave cache hashes.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `food_prices_from_acquired` | `lsms_library/transformations.py:5560` | Derives `food_prices` for `units in {'kgvalue', 'kgprice', 'unitvalue', 'unitprice'}`; documents `#845` Uganda/Panama/GhanaLSS/Guatemala/Serbia rates | yes | reuse (read-only) |
| `_drop_unpriceable` | `lsms_library/transformations.py:303` | Drops `0`/`inf`/`NaN` and by-design currency/unknown/money-only rows; records `attrs['price_rows_dropped']` | yes | reuse (read-only) |
| `_is_currency_denominated` | `lsms_library/transformations.py:85` | Identifies currency-denominated `u` labels (`_CURRENCY_DENOMINATED_UNITS = {'value'}`) | yes | reuse |
| `Country._FOOD_DERIVED` / `Country.__getattr__` | `lsms_library/country.py:12335` / `12513` | Dispatches `food_prices`, `food_quantities`, `food_expenditures` from `food_acquired` and passes through `_finalize_result` | yes | inspect / probe only |
| `Country._finalize_result` | `lsms_library/country.py:6630` | Read-path post-cache pipeline; listed in `_EXCLUDED_CALLABLES` so edits move `0` hashes | yes | inspect / probe only |
| `_build_registry._EXCLUDED_CALLABLES` | `lsms_library/_build_registry.py:119` | Excludes read-path / audit / mechanism callables from `_closure_parts` | yes | reuse / probe |
| `_build_registry._BUILD_TRANSFORMS` | `lsms_library/_build_registry.py:70` | 18 `@build_transform`-tagged build entry points folded into `build_transforms_fingerprint` | yes | reuse / probe |
| `_build_registry.framework_imports_fingerprint` | `lsms_library/_build_registry.py:851` | Hashes transitive `lsms_library` closures imported by country/wave `_/*.py` scripts | yes | reuse / probe |
| `GhanaLSS/_/nutrition.py` | `lsms_library/countries/GhanaLSS/_/nutrition.py:165` | Imports `food_quantities_from_acquired` from `lsms_library.transformations` (also in `Ethiopia` & `Uganda`), folding 83 `transformations` symbols into `framework_imports_fingerprint` | yes | probe target |
| `GhanaLSS/_/derivations.yml` | `lsms_library/countries/GhanaLSS/_/derivations.yml:160` | Registers `GhanaLSS::food_acquired::8h-farmgate` (`Expenditure = Quantity * Price`) | yes | reuse / verify |
| `_burkina_rice_pasta_nsu_audit.py` | `lsms_library/_burkina_rice_pasta_nsu_audit.py:1` | Precedent pattern for unimported read-only audit module with AST/closure isolation tests | yes | pattern reuse |

## §3 Definitions & conventions in force

- **`food_acquired` canonical schema**: `lsms_library/data_info.yml` (`Quantity`,
  `Expenditure`, `Price`, optional `Derivation`, index `(t, v, i, j, u, s)` plus
  country-local `visit` on `GhanaLSS`); per `STANDING.md §3`.
- **`food_prices(units=)` modes**: `lsms_library/transformations.py:5560-5635` and
  `lsms_library/country.py:13161-13190`. `'unitvalue'` drops `u='Value'` and
  `u='Unknown'` by label (GH `#1129` / `#1068`), whereas `'unitprice'` retains
  reported `Price` rows.
- **`Uganda` Price provenance exemplar**: `lsms_library/countries/Uganda/_/CONTENTS.org:1631-1720`
  (GH `#845`, `#2014`) — wave-by-wave raw vs served agreement table, residual
  characterization, and usage guidance.
- **Currency-denominated units**: `u='Value'` carries `Quantity == Expenditure` in
  `Panama` (`1997`/`2003`/`2008`) and `GhanaLSS` (where `Expenditure / Quantity == 1.0`
  tautologically), whereas `Serbia` (`2007`) carries `Quantity = NaN` except 5 stray
  `kol` punches (`Serbia/_/CONTENTS.org:556-565`).
- **`GhanaLSS::food_acquired::8h-farmgate`**: `GhanaLSS/_/derivations.yml:160` and
  `GhanaLSS/_/CONTENTS.org:1431-1481` — `Price` is elicited on Section 8H (`s='produced'`),
  and `Expenditure = Quantity * Price` is library-derived in GLSS4–7 (`1991-92` is
  deliberately unvalued).

## §4 Invariants & assumptions

- Per `STANDING.md §4`: sanctioned IO only (`Country`, `get_dataframe`, `df_from_orgfile`,
  `countries_root`); never `pyreadstat` / `pd.read_stata` / `dvc` CLI; no in-tree
  `.parquet` writes.
- **Zero cache-hash movement**: this task adds only an unimported diagnostic module,
  tests, and ledger; `0` of `38` configured countries' `Country._table_cache_hash`
  (`640` total), `Wave._input_hash` (`2,767` total), `framework_imports_fingerprint`,
  or `build_transforms_fingerprint` (`59` tables) move.
- **No hardcoded 64-char hex hashes** in tests; verify format and determinism instead.
- **Synthetic IDs only** (`'syn_hh_*'`, `'syn_ea_*'`) in tests; zero real household IDs
  or local/scratch paths in any tracked file.
- **GhanaLSS `sample` performance invariant**: on restricted L1 scopes lacking
  `GhanaLSS/1987-88/Data/Y01A.DAT`, calling `Country('GhanaLSS').food_prices()` re-triggers
  `sample` fallback; load `Country(c).food_acquired()` once per country and invoke
  `transformations.food_prices_from_acquired(fa, units=...)` in memory.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| `food_acquired` loading | reuse `Country(c).food_acquired()` (cached once per country) | §0 canonical API |
| `unitprice` vs `unitvalue` derivation | reuse `transformations.food_prices_from_acquired` | §2 canonical derivation; avoids re-running `sample` join |
| Raw source file reads | reuse `local_tools.get_dataframe` / `df_from_orgfile` / `paths.countries_root` | §4 sanctioned IO |
| Build-closure inspection | reuse `_build_registry._closure_parts`, `_BUILD_TRANSFORMS`, `_EXCLUDED_CALLABLES`, `framework_imports_fingerprint` | §2 exact cache-hash machinery |
| Read-time `>90%` redundancy warning prototype | new (`lsms_library/_nonisa_price_provenance_audit.py::check_price_unitvalue_redundancy`) | No read-time `unitprice`-vs-`unitvalue` redundancy warning exists yet (GH `#845` item (a)) |
| Per-country residual decompositions | new (`decompose_panama_2008_multi_row`, `decompose_guatemala_2000_pairs`, `decompose_serbia_2007_diary`) | Task-specific provenance forensics for GH `#845` item (b), unimported by any build path |

## §6 Open questions for the human

- Should the live read-time `PriceUnitValueRedundancyWarning` (GH `#845` item (a)) be
  wired into `Country.__getattr__` / `Country._finalize_result` (listed in
  `_EXCLUDED_CALLABLES`, `0/38` hashes moved) or directly inside
  `transformations.food_prices_from_acquired` (also `0/38` hashes moved today, but
  unprotected if a future country script imports `food_prices_from_acquired` unless
  also excluded)? Recommendation: place the warn-once gate in a dedicated read-only
  helper listed in `_build_registry._EXCLUDED_CALLABLES` and invoke it from the
  `country.py` read path (or `food_prices_from_acquired` with `_EXCLUDED_CALLABLES`
  entry), and decide whether the threshold should evaluate per-source `(t, s)` slices
  in addition to pooled country level (since `Serbia` 2007 sits at `88.51%` pooled at
  `rtol=1e-4` vs `95.06%` `inkind` / `91.19%` `produced` and `90.18%` pooled at `rtol=1e-2`).
- Should `Panama/2008/_/food_acquired.py`'s 12 `j='Otros'` multi-row groups (`8`
  differing prices from `_g['Price'].mean()`), `Guatemala/2000/_/food_acquired.py`'s
  `4,445` harmonized-pair differences (`median(p_k)` vs `sum(E)/sum(Q)`), or
  `Serbia/2007/_/food_acquired.py`'s library-derived `Price` column be dropped or
  left as-is with `CONTENTS.org` provenance documentation?

---
### Phase 3 — verification (fill at task end)

- `PriceUnitValueRedundancyWarning` / `check_price_unitvalue_redundancy` — OK (anchored on §2, §5): new unimported prototype; reuses `transformations._is_currency_denominated`; never mutates inputs; warn-once keyed by `(country, units)`.
- `summarize_price_agreement_by_wave_source` / `compare_unitprice_vs_unitvalue` — OK (anchored on §2, §4, §5): reuses `transformations.food_prices_from_acquired` in memory on cached `food_acquired` frames.
- `decompose_panama_2008_multi_row` / `decompose_guatemala_2000_pairs` / `decompose_serbia_2007_diary` — OK (anchored on §3, §4, §5): pure read-only forensic functions using sanctioned `get_dataframe`/`df_from_orgfile`/`countries_root`; zero build-path imports.
- `probe_cache_closure_placement` — OK (anchored on §2, §4): directly queries `_build_registry._BUILD_TRANSFORMS`, `_EXCLUDED_CALLABLES`, `_closure_parts`, and `framework_imports_fingerprint` without modifying any framework file (`0/38` configured countries moved).

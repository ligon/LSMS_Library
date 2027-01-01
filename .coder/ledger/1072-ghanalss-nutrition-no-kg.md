# Prior-Art Ledger — GH #1072 (`GhanaLSS/_/nutrition.py` `no_kg` pass-through)

> Per-task ledger. Living, git-tracked snapshot of the machinery, definitions,
> and conventions that bear on GH #1072. Inherits the repo §0 baseline in
> `.coder/ledger/STANDING.md`.

**Search tier used:** ripgrep + git (floor). Re-verified line anchors against
the pinned commit before editing.

## §1 Task, restated
In `lsms_library/countries/GhanaLSS/_/nutrition.py`, `_quantities()` builds
household kilogram food quantities by dropping `NON_PHYSICAL_UNITS = {'value',
'all', 'none'}` from `Country('GhanaLSS').food_acquired()` and calling
`transformations.food_quantities_from_acquired(fa, units='kgs')` directly
rather than calling `Country('GhanaLSS').food_quantities()` (because `u='All'`
still receives inferred kilograms on the `Country` API path). That direct call
omitted `no_kg=c._no_kg_factor_cells()`, so the six `Egg` count-unit cells
declared in `lsms_library/countries/GhanaLSS/_/no_kg_factor.yml` (`Single`,
`Piece`, `Ball`, `Pair`, `Dozen`, `Crate`) still received inferred kilograms
in `GhanaLSS`'s `nutrition` table (16,633 rows across 2005-06, 2012-13, and
2016-17), contradicting `Country('GhanaLSS').food_quantities(units='kgs')`.
Item 2 of GH #1072 (hashing `_/no_kg_factor.yml` into country-table cache
hashes) was already implemented in GH #2089 / PR #2487 (`_no_kg_factor_hash_parts`).
This task passes `no_kg=c._no_kg_factor_cells()` in `GhanaLSS/_/nutrition.py`,
evaluates optional `unit_kg=c._unit_kg_factors()` separately without silently
enabling it, and verifies both the data effect and cache-hash invalidation.

## §2 Existing machinery (this task's area)
Inherits `.coder/ledger/STANDING.md §2`. Task-specific anchors:

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `Country._no_kg_factor_cells` | `lsms_library/country.py:4581` | Reads `countries/{C}/_/no_kg_factor.yml` at read time into `tuple[tuple[str, str \| None], ...]` | `tests/test_gh1042_missing_unit_spellings.py`, `tests/test_gh2089_no_kg_factor_hash.py` | reuse |
| `Country._unit_kg_factors` | `lsms_library/country.py:4507` | Composes country + global `u` and `u_kg` tables into `{unit_lower: kg}` (returns `{'quintal': 100.0}` for GhanaLSS) | `tests/test_gh919_country_qualified_units.py` | evaluate only (not enabled) |
| `_no_kg_factor_hash_parts` | `lsms_library/country.py:1832` | Content-hashes `_/no_kg_factor.yml` into `Country._own_table_cache_hash` (GH #2089) | `tests/test_gh2089_no_kg_factor_hash.py` | reuse + test for GhanaLSS `nutrition` |
| `Country._FOOD_DERIVED` dispatch | `lsms_library/country.py:12539-12542` | Passes `unit_kg=self._unit_kg_factors()` and `no_kg=self._no_kg_factor_cells()` into `food_quantities_from_acquired` | food derivation suites | match `no_kg` contract |
| `food_quantities_from_acquired` | `lsms_library/transformations.py:5407` | Converts `food_acquired` quantities to kg via `food_kg_factors(..., unit_kg=unit_kg, no_kg=no_kg)` | `tests/test_food_prices_units_kwarg.py`, `tests/test_gh1042_missing_unit_spellings.py` | reuse |
| `GhanaLSS/_/nutrition.py::_quantities` | `lsms_library/countries/GhanaLSS/_/nutrition.py:162` | Filters `NON_PHYSICAL_UNITS`, calls `food_quantities_from_acquired`, aggregates `u=='kg'` to `(i, t, j)` | `tests/test_ghanalss_nutrition.py`, `tests/test_gh1509_data_pins.py` | extend (pass `no_kg`, factor `_quantities_from_acquired`) |
| `Uganda/_/nutrition.py`, `Ethiopia/_/nutrition.py` | `lsms_library/countries/{Uganda,Ethiopia}/_/nutrition.py` | Sibling nutrition builders; call `Country.food_quantities()` directly (automatically receive `no_kg` and `unit_kg`) | `tests/test_gh1509_build_time_food_api_dependency.py` | reference only |

## §3 Definitions & conventions in force
Per `STANDING.md §3`, `lsms_library/data_info.yml`, and `GhanaLSS/_/CONTENTS.org`:

- **`no_kg_factor.yml`** (`lsms_library/countries/GhanaLSS/_/no_kg_factor.yml:1-39`): declares `(item, unit)` cells whose price-ratio kg inference is known-wrong; rows on declared cells receive `KgFactorSource == 'none'` and stay in their native unit (not tagged `u == 'kg'`). For GhanaLSS: `Egg` on `[Single, Piece, Ball, Pair, Dozen, Crate]`.
- **`NON_PHYSICAL_UNITS`** (`lsms_library/countries/GhanaLSS/_/nutrition.py:109`, `GhanaLSS/_/CONTENTS.org:2827-2834`): `{'value', 'all', 'none'}` dropped prior to `food_quantities_from_acquired`. Must stay even after GH #770 because `u='All'` (149,242 rows across 1991-92 through 2012-13) still receives inferred kg on the `Country.food_quantities()` path.
- **Post-GH #1509 Egg factor baseline** (`GhanaLSS/_/CONTENTS.org:6280-6305`): after purchases-only kg evidence (#1509, 2026-11-12), the baseline inferred factor for `(Egg, Single)` changed from `0.5006 kg` (Oct 2026, #1042) to `0.001200 kg` (with `Ball` 0.0012, `Piece` 0.0012, `Dozen` 0.024, `Crate` 0.030, `Pair` 0.034375). Passing `no_kg` removes all 16,633 declared rows (`-159.742902 kg`, `-7,138` `(i,t,j)` cells, `-15` households in 2012-13, `-239,614.35 kcal` Energy, `-21,565.29 g` Protein).
- **WAFCT Egg density** (`GhanaLSS/_/fct_west_africa.org`, code `08_001`): `1,500.0 kcal/kg` Energy, `135.0 g/kg` Protein (`150 kcal` and `13.5 g` per 100 g EP, multiplied by `HECTOGRAMS_PER_KG = 10`).

## §4 Invariants & assumptions
Per `STANDING.md §4` plus task-specific invariants:

- **Do NOT replace `_quantities` with `c.food_quantities()`** (`GhanaLSS/_/CONTENTS.org:2827-2834`): `c.food_quantities(units='kgs')` converts `149,242` `u='All'` rows (`226,631.92 kg`, including `12,928` `Egg/All` rows = `23,584.02 kg`), which `nutrition.py` deliberately excludes via `NON_PHYSICAL_UNITS`.
- **Keep `from lsms_library.transformations import food_quantities_from_acquired`** inside `GhanaLSS/_/nutrition.py` (`tests/test_gh1509_build_time_food_api_dependency.py`): `framework_imports_fingerprint` walks AST imports of `*/_/*.py` to version the kilogram ladder into `GhanaLSS`'s cache hashes.
- **No silent `unit_kg=` enablement**: `Country('GhanaLSS')._unit_kg_factors()` returns `{'quintal': 100.0}` (inherited from global `u_kg`). Measured on held GhanaLSS data: `0` rows carry `u='quintal'`, so passing `unit_kg=c._unit_kg_factors()` is currently byte-identical (`0` cells, `0.0 kg`, `0.0 kcal` difference vs `no_kg` alone), but left off in `nutrition.py` so the maintainer can decide explicitly whether to opt in.
- **Cache-hash blast radius** (`lsms_library/country.py:2667,7170`): `_BUILD_INPUT_SUFFIXES` includes `.py`, so editing `GhanaLSS/_/nutrition.py` updates `binp:nutrition.py=` / `cbinp:nutrition.py=` across all 22 `GhanaLSS` tables and **0** tables in the other 37 countries; only `GhanaLSS` `nutrition` changes values.
- **Pinned total in `tests/test_gh1509_data_pins.py:57`**: `GHANALSS_ENERGY` pinned the pre-fix total `15_455_968_761.197968` at `rel=1e-6`. Removing the 16,633 declared-none Egg rows moves `GHANALSS_ENERGY` by `-239,614.353584 kcal` (`-1.55e-5` relative) to `15_455_729_146.844383`, requiring a documented pin update per `test_gh1509_data_pins.py:19-20`.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Declared no-kg cells | reuse `Country._no_kg_factor_cells()` | Single authoritative reader of `_/no_kg_factor.yml` (`country.py:4581`) |
| Kilogram conversion | reuse `transformations.food_quantities_from_acquired(..., no_kg=...)` | Same transform used by `Country._FOOD_DERIVED` (`country.py:12542`) |
| Cache invalidation on `no_kg_factor.yml` | reuse `_no_kg_factor_hash_parts` | Already wired into `Country._own_table_cache_hash` (GH #2089, `country.py:7181`) |
| `_quantities_from_acquired` helper | extend `GhanaLSS/_/nutrition.py` | Thin pure-DataFrame extraction of `_quantities()` body so offline unit tests can exercise the exact filter + `no_kg` pass-through without held microdata |

## §6 Open questions for the human
- **`unit_kg=c._unit_kg_factors()` in `GhanaLSS/_/nutrition.py`**: Today `c._unit_kg_factors()` is `{'quintal': 100.0}` and matches `0` rows in `GhanaLSS` `food_acquired`, making it a byte-identical no-op. Should `GhanaLSS/_/nutrition.py` also forward `unit_kg=c._unit_kg_factors()` for parity with `Country.food_quantities()` in case GhanaLSS ever declares a `u_kg` entry, or keep `no_kg=` only?
- **`u='All'` on `Egg` (pre-existing GH #1042 residual)**: `nutrition.py` already drops `u='All'` via `NON_PHYSICAL_UNITS`, whereas `Country('GhanaLSS').food_quantities(units='kgs')` still converts `149,242` `u='All'` rows (`226,631.92 kg`, including `12,928` `Egg/All` rows = `23,584.02 kg`). Out of scope for GH #1072.

---
### Phase 3 — verification (fill at task end)
- `GhanaLSS/_/nutrition.py::_quantities_from_acquired` — OK (anchored on §2, §4, §5): pure-DataFrame helper preserving `NON_PHYSICAL_UNITS` drop, AST import of `food_quantities_from_acquired`, and `no_kg=` forwarding.
- `GhanaLSS/_/nutrition.py::_quantities` — OK (anchored on §1, §2, §5): passes `no_kg=c._no_kg_factor_cells()` from `Country('GhanaLSS')`, does not silently enable `unit_kg=`.
- `tests/test_gh1509_data_pins.py::GHANALSS_ENERGY` — OK (anchored on §3, §4): updated from `15_455_968_761.197968` to `15_455_729_146.844383` (`-239,614.35 kcal`, exact `-159.742902 kg * 1,500 kcal/kg` for WAFCT `08_001`) with GH #1072 provenance comment, keeping `rel=1e-6`.
- `tests/test_gh1072_ghanalss_nutrition_no_kg.py` — OK (anchored on §1, §2, §4): verifies synthetic offline `NON_PHYSICAL_UNITS` + `no_kg` behavior, dynamic `no_kg_factor.yml` cache-hash sensitivity on `Country('GhanaLSS')._table_cache_hash('nutrition')`, and held-data GhanaLSS parity with `Country.food_quantities(units='kgs')` on physical rows.

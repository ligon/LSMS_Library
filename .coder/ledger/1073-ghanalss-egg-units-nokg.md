# Prior-Art Ledger — GH #1073 (`GhanaLSS` Egg Units Priced Like One Egg & `no_kg_factor.yml` Policy Comparison)

> Per-task ledger inheriting the repo §0 baseline in `.coder/ledger/STANDING.md`.
> Read-only pre-ruling diagnostic and policy-comparison audit; zero `GhanaLSS`
> config or cache hashes moved.

**Search tier used:** ripgrep + git (floor; direct inspection of `lsms_library/transformations.py`, `lsms_library/country.py`, `lsms_library/countries/GhanaLSS/_/CONTENTS.org`, `no_kg_factor.yml`, `nutrition.py`, `unit_labels.org`, `categorical_mapping.org`, and `tests/test_gh1042_missing_unit_spellings.py`).

## §1 Task, restated
Produce a read-only empirical census and 3-option (+ sub-option) policy comparison for GH `#1073` on `Country('GhanaLSS').food_acquired()` across all 7 GLSS waves (`1987-88`..`2016-17`), without mutating `GhanaLSS/_/no_kg_factor.yml`, `GhanaLSS/_/CONTENTS.org`, `GhanaLSS/_/nutrition.py`, or any wave builder:

1. **Complete per-`(t, s, u)` and per-`u` `Egg` census** (`82,745` rows across `40` distinct units; plus `Other Eggs` `284` rows in `1991-92`/`1998-99`, 100% `u='Value'`), mapping native wave item codes/labels to harmonized `'Egg'` and reporting quantity distributions, expenditure totals, median/IQR unit values (`Expenditure / Quantity`), ratios to same-wave `Single` and `Crate` medians, current `KgFactorSource` / `kg_per_unit`, unmasked counterfactuals, and served kg.
2. **Root-cause audit of `Egg` metric rows** explaining both broken `(t, Egg)` baselines under the post-GH `#1509` purchase/non-purchase split:
   - Non-purchase (`s='produced'`): `286` produced `Kg` rows (`517.70 kg`; `288` total with `2` `2016-17` purchased rows = `518.70 kg`) price at `1.00x` of same-wave `Single` in `2005-06` (`1,000` cedis) and `2012-13` (`0.40` GHS; `144 / 211 = 68.2%` within `[0.5x, 2x]` of `Single`), causing `item_unit_nonpurchase` to serve `1.0 kg` per egg on `All` (`12,928` rows, `23,584.02 kg`), `Nut` (`146`, `493.00 kg`), `Finger` (`141`, `479.00 kg`), `Stick` (`41`, `141.00 kg`), `Barrel` (`14`, `41.00 kg`), `2.0 kg` on `Bunch` (`13`, `154.00 kg`), and `0.5 kg` on `Tuber` (`6`, `6.50 kg`).
   - Purchase (`s='purchased'`): in `2016-17` (the only wave with physical egg purchases), `26` `Milliliter` rows (`0.60 GHS` = `1.00x Single`) and `12` `Gram` rows (`0.50 GHS` = `0.833x Single`) make up `38 / 44` purchased metric rows, putting the `(2016-17, Egg)` purchase baseline at `500 GHS/kg` (~1,000x too high) and driving `item_unit` factors to `0.0012–0.030 kg` (including undeclared `Heap` `0.0050 kg` and `Satchet` `0.0014 kg`).
3. **Audit of `u == 'All'`** (`149,242` rows across `1991-92`..`2012-13`, `0` in `2016-17`, 100% `produced`), refuting the `"non-count"` description in `GhanaLSS/_/no_kg_factor.yml` for `Egg` and documenting why `GhanaLSS/_/nutrition.py` drops `'all'` in `NON_PHYSICAL_UNITS` while `Country.food_quantities()` does not.
4. **In-memory policy comparison** across `unmasked`, `baseline`, `option_i` (`- item: Egg`, no `units`), `option_ii` (add `All`, `Nut`, `Finger`, `Stick`, `Barrel`, `Bunch`), `option_ii_b` (add remaining item-rung units `Tuber`, `Heap`, `Satchet`), and `option_iii` (evidence text only) across `food_kg_factors`, `food_quantities(units='kgs')`, `food_prices`, `nutrition._quantities` (with `no_kg` wired), and exact non-`Egg` `u`-pooled spillover verification.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `food_kg_factors`, `_declared_no_kg_mask`, `FOOD_KG_FACTOR_LAYERS` | `lsms_library/transformations.py:2275,2827,3330` | Computes per-row kg factors across purchase/non-purchase rungs (GH `#1509`) and post-masks `no_kg` declared cells (GH `#1042`) without re-estimating other rows | `tests/test_gh1042_missing_unit_spellings.py` | reuse |
| `food_quantities_from_acquired`, `food_prices_from_acquired`, `_apply_kg_conversion`, `_drop_unpriceable` | `lsms_library/transformations.py:5407,5560` | Runtime derived food quantity (`'kgs'` / `'units'`) and price (`'kgvalue'` / `'kgprice'` / `'unitvalue'` / `'unitprice'`) tables | `STANDING.md §2` | reuse |
| `Country._no_kg_factor_cells`, `_no_kg_factor_hash_parts`, `Country._unit_kg_factors`, `_categorical_key_column` | `lsms_library/country.py:1648,1832,4507,4581` | Reads `_/no_kg_factor.yml` at read time, hashes its bytes into L2-country hashes (GH `#2089`), loads `unit_kg`, resolves org-table key columns | `tests/test_gh1042_missing_unit_spellings.py` | reuse |
| `GhanaLSS/_/no_kg_factor.yml` | `lsms_library/countries/GhanaLSS/_/no_kg_factor.yml:1-39` | Declares `Egg` on `[Single, Piece, Ball, Pair, Dozen, Crate]`; `evidence` calls `All` `"non-count"` | `tests/test_gh1042_missing_unit_spellings.py:508` | read-only |
| `GhanaLSS/_/nutrition.py` (`NON_PHYSICAL_UNITS`, `_quantities`) | `lsms_library/countries/GhanaLSS/_/nutrition.py:106,162` | Drops `{'value', 'all', 'none'}` before calling `food_quantities_from_acquired(fa, units='kgs')` without `no_kg` | `tests/` | read-only (mirror in simulation) |
| `_ghanalss_egg_units_nokg_audit` | `lsms_library/_ghanalss_egg_units_nokg_audit.py` | Read-only census, `u='All'` audit, cached single-load `fa` simulator, and verified post-mask policy comparison across all derived tables | `tests/test_gh1073_ghanalss_egg_units_nokg.py` | new (unimported by builders) |

## §3 Definitions & conventions in force
- **Canonical schema & derived food tables**: per `STANDING.md §3` and `lsms_library/data_info.yml` (`Kilogram` canonicalizes to served `Kg` via `_enforce_canonical_spellings`; `American Tin (Olonka)` canonicalizes to `American Tin` via `GhanaLSS/_/unit_labels.org`).
- **Item-level `no_kg` declaration (`GH #1042`)**: `lsms_library/transformations.py:2862-2880,3324-3363` and `GhanaLSS/_/CONTENTS.org:2389-2514`. Refuses inferred rungs (`item_unit`, `item_unit_tight`, `item_unit_nonpurchase`, `unit`, `unit_nonpurchase`) to `'none'`, preserves `survey_kg` and `metric`, and applies strictly AFTER `_pooled_kg_rungs` so declared rows never re-estimate other items' factors.
- **Purchase / non-purchase evidence split (`GH #1509`)**: `lsms_library/transformations.py:2960-3040`. `item_unit` / `unit` read `s == 'purchased'` only; cells with zero priced purchases fall to `item_unit_nonpurchase` > `unit` > `unit_nonpurchase` > `none`. This split post-dates `GH #1042`'s `2026-10-18` measurement (`CONTENTS.org:2424-2456`), moving unmasked `(Egg, Single)` from `0.5006 kg` to `0.0012 kg` while leaving non-purchase `All`/`Nut`/`Finger`/`Stick`/`Barrel`/`Bunch` at `1.0–2.0 kg`.
- **`no_kg_factor.yml` L2-country hash (`GH #2089`)**: `lsms_library/country.py:1832,7181` and `GhanaLSS/_/CONTENTS.org:2509-2514`. File bytes are already hashed into GhanaLSS L2-country hashes, while `GhanaLSS/_/nutrition.py:_quantities` still omits `no_kg`.

## §4 Invariants & assumptions
- All repo-wide invariants in `STANDING.md §4` (sanctioned `Country` / `df_from_orgfile` / `countries_root` / `_categorical_key_column` IO; explicit `encoding="utf-8"`; pandas 3.0 compliance).
- **Zero build/cache coupling & conflict avoidance**: `lsms_library/_ghanalss_egg_units_nokg_audit.py` MUST NOT be imported by any library or builder module, registers zero `@build_transform` hooks, and touches zero files under `lsms_library/countries/` (`0` cache hashes moved).
- **Single-load performance**: `Country('GhanaLSS').food_acquired()` and unmasked `food_kg_factors` are computed once per process (`@functools.lru_cache(maxsize=1)` / module-scoped pytest fixture); policy options are evaluated by applying the exact `_declared_no_kg_mask` post-mask (verified bit-for-bit against direct `food_kg_factors`).
- **Privacy**: Aggregate counts, quantiles, totals, and ratios only; zero household IDs in tracked files.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Base kg factors (`kg_per_unit`, `KgFactorSource`, `kg_unit`, `kg_cell_has_purchase`) | reuse `transformations.food_kg_factors` | Canonical ladder implementation |
| `no_kg` row matching | reuse `transformations._declared_no_kg_mask` | Exact normalized matching rule used by `food_kg_factors` |
| Policy post-masking over a single unmasked `food_kg_factors` pass | new `apply_no_kg_declaration` in `_ghanalss_egg_units_nokg_audit.py` | Avoids 6x redundant 55s `_pooled_kg_rungs` passes on 5.45M rows; verified bit-for-bit against direct `food_kg_factors` |
| Derived `food_quantities(units='kgs')`, `food_prices(units='kgvalue'|'kgprice')`, `nutrition._quantities` from precomputed `kgf` | extend `_apply_kg_conversion` / `_drop_unpriceable` in `_ghanalss_egg_units_nokg_audit.py` | Reuses exact core helpers without re-running `food_kg_factors`; verified bit-for-bit against `food_quantities_from_acquired` and `food_prices_from_acquired` |
| Native-label inspection & `u='All'` cross-item pricing census | new in `_ghanalss_egg_units_nokg_audit.py` | Read-only GH `#1073` diagnostic; uses sanctioned `df_from_orgfile` + `_categorical_key_column` |

## §6 Open questions for the human
- **Option selection for GH `#1073`**: Given that (a) `Crate` (`1,636` rows) and `Dozen` (`42` rows) are already declared in `Baseline`, (b) all `33` non-metric `Egg` units with an inferred factor receive implausible weights (either `~1.0 kg/egg` from the produced `Kg` baseline, `~1–5 g` from the `2016-17` `Milliliter`/`Gram` `500 GHS/kg` purchased baseline, or arbitrary cross-item container weights like `0.4536 kg` for `Bowl`/`American Tin`), and (c) `no_kg` causes **exact zero spillover** onto all `5,363,800` non-`Egg` rows, should `GhanaLSS/_/no_kg_factor.yml` move to **Option (i)** (`- item: Egg` with no `units`, reporting `30,199` `kg_factor_declared_none.rows_refused` = `30,188` active inferred rows + `11` `(2016-17, Egg, Other Unit)` rows shifting attribution from `kg_factor_catch_all`, and leaving only `344` metric rows / `537.28 kg`), or **Option (ii)** (leaving `272` inferred rows / `152.48 kg` across `20` residual units including `Heap`, `Satchet`, `Tuber`, `Bowl`, `American Tin`, `Gallon`)?
- **Separate metric-rung follow-up (outside `no_kg_factor.yml` by design)**: Should the `286` produced `Egg` `Kg` rows (`517.70 kg`, priced at `1.00x Single`) and `38` `2016-17` purchased `Milliliter`/`Gram` `Egg` rows (`0.138 kg`, which poison the `2016-17` purchased `(t, Egg)` baseline to `500 GHS/kg`) be addressed in a separate wave/metric ruling?
- **Separate `nutrition.py` follow-up (GH `#1042` / `#2089` residual)**: Should `GhanaLSS/_/nutrition.py::_quantities` now wire `no_kg=c._no_kg_factor_cells()` (and `unit_kg=c._unit_kg_factors()`) so `nutrition` reflects the `no_kg_factor.yml` ruling (`Egg` drops from `7,530` cells / `2,157.50 kg` to `148` cells / `537.28 kg` under Option (i))?

---
### Phase 3 — verification
- `lsms_library/_ghanalss_egg_units_nokg_audit.py::apply_no_kg_declaration` — `OK (anchored on §2, §3, §5)`: reuses `_declared_no_kg_mask` and mirrors `food_kg_factors` post-masking; verified bit-for-bit against direct `food_kg_factors` on synthetic and full 5,446,545-row `GhanaLSS` frames.
- `lsms_library/_ghanalss_egg_units_nokg_audit.py::inspect_ghanalss_egg_native_labels` — `OK (anchored on §2, §4)`: sanctioned `df_from_orgfile`, `countries_root()`, and `_categorical_key_column` IO only; enumerates all 7 waves' native `Egg` and `Other Eggs` labels.
- `lsms_library/_ghanalss_egg_units_nokg_audit.py::build_egg_unit_census` — `OK (anchored on §1, §3, §4)`: tabulates all `82,745` `Egg` rows across `40` units and `7` waves, pins both the produced `Kg` (`288` rows / `518.70 kg`) and `2016-17` purchased `Milliliter`/`Gram` (`500 GHS/kg`) broken baselines, and emits zero household IDs.
- `lsms_library/_ghanalss_egg_units_nokg_audit.py::audit_all_unit_pricing` — `OK (anchored on §1, §3)`: audits all `149,242` `u == 'All'` rows (`0` in `2016-17`, 100% `produced`), quantifies `Egg` `All` = `1.00x Single` vs non-`Egg` foods, and documents `nutrition.py`'s `NON_PHYSICAL_UNITS`.
- `lsms_library/_ghanalss_egg_units_nokg_audit.py::simulate_no_kg_policies` — `OK (anchored on §2, §3, §4, §5)`: simulates all options in memory on one loaded `fa`, verifies bit-for-bit agreement with `food_quantities_from_acquired` and `food_prices_from_acquired`, proves `0`-row non-`Egg` spillover, and models `nutrition._quantities` with `no_kg` wired.
- `tests/test_gh1073_ghanalss_egg_units_nokg.py` — `OK (anchored on §4)`: offline synthetic unit tests, AST + `_BUILD_TRANSFORMS`/`_closure_parts` + deterministic 64-hex zero-hash-coupling proof, and `@pytest.mark.requires_s3` held-data assertions using a module-scoped single-load fixture.

# Prior-Art Ledger — GH #2090 (`volume_as_mass=False` pooled `unit` fallback on known-volume containers)

> Per-task ledger inheriting the repo §0 baseline in `.coder/ledger/STANDING.md`.
> Keep the `§N` numbers; code comments, tests, and the final report cite them.

**Search tier used:** ripgrep + git floor (no live network/gitnexus writes; read-only local tree at pinned `development` commit `7742cbcd45797ffb33fda6aaf60e43bbcab80dae`).

## §1 Task, restated

Assess the interaction between `volume_as_mass=False` and the food kilogram inference ladder (`food_kg_factors` / `food_quantities_from_acquired` / `_get_kg_factors`) on explicit-volume unit labels — anchored on Uganda `2019-20` `food_acquired` cooking-oil sachets (`CEB03C` codes `800/801/802` -> `Sachet (25 ml)`, `Sachet (50 ml)`, `Sachet (100 ml)`, restored under GH `#1990`) and audited cross-country across the corpus `u` vocabularies and the five held L1 waves (`Uganda/{2018-19,2019-20}`, `Malawi/2019-20`, and `Benin/2018-19` & `Senegal/2018-19` via held `s07b`). Produce an unimported pure-DataFrame simulation & audit module (`lsms_library/_volume_unit_kg_fallback_audit.py`), offline + held-data regression tests (`tests/test_gh2090_volume_unit_kg_fallback.py`), and a narrowed Tier-C maintainer ruling without changing served defaults or moving any cache hash.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `KNOWN_METRIC` / `_FLUID_UNITS` | `lsms_library/transformations.py:1738` / `:1770` | Canonical metric factor dict and fluid subset stripped when `volume_as_mass=False` | `tests/test_volume_as_mass_kwarg.py` | reuse (read-only) |
| `_EXPLICIT_METRIC_PATTERNS` / `_parse_explicit_metric` | `lsms_library/transformations.py:1821` / `:1898` | Regex parser reading stated mass/volume off unit labels; skips volume patterns when `volume_as_mass=False` | `tests/test_volume_as_mass_kwarg.py`, `tests/test_gh1990_uganda_food_units.py` | reuse (read-only) |
| `_seeded_kg_factors` / `_get_kg_factors` | `lsms_library/transformations.py:1992` / `:2050` | Builds deterministic `metric` seeds (plus `unit_kg` overrides) and legacy `u`-keyed price-ratio fallback | `tests/test_volume_as_mass_kwarg.py` | reuse (read-only) |
| `_BASELINE_UNIT_CONVERSION` | `lsms_library/transformations.py:1248` | Mass-only 8-key map (`kg/kilogram/gram/g/pound/lbs/kilogramme/gramm`) anchoring `conversion_to_kgs` per-kg reference prices | `tests/test_food_kg_inference.py` | reuse (read-only) |
| `conversion_to_kgs` | `lsms_library/transformations.py:1351` | Computes `(t, j)` item-arm (`item_unit` / `item_unit_tight`) and household-keyed `(t, [m,] i)` pooled `unit` (`item_col=None`) price ratios | `tests/test_food_kg_inference.py` | reuse (read-only) |
| `food_kg_factors` / `FOOD_KG_FACTOR_LAYERS` | `lsms_library/transformations.py:2827` / `:2241` | Per-row food kg ladder: `survey_kg > metric > item_unit > item_unit_tight > item_unit_nonpurchase > unit > unit_nonpurchase > none` | `tests/test_food_kg_inference.py`, `tests/test_gh1509_unit_nonpurchase_rung.py` | reuse (read-only) |
| `food_quantities_from_acquired` | `lsms_library/transformations.py:5407` | Applies `food_kg_factors` and carries unconvertible rows in native `u` (`units='kgs'`) | `tests/test_volume_as_mass_kwarg.py`, `tests/test_gh1990_uganda_food_units.py` | reuse (read-only) |
| `_food_iu.explicit_unit` / `annotate_reported` / `annotate_food` / `_Reports` | `lsms_library/_food_iu.py:109` / `:270` / `:275` / `:151` | Dimension-aware IU annotation keeping `L` separate from `kg`; `_Reports.evidence` explicitly blocks `self.volume` rows from price inference even though `food_kg_factors(..., volume_as_mass=False)` alone still runs it | `tests/test_food_iu_ladder.py`, `tests/test_food_iu_api.py` | reuse (read-only) |
| `lsms_library/_volume_unit_kg_fallback_audit.py` | `lsms_library/_volume_unit_kg_fallback_audit.py:1` | Unimported pure-DataFrame policy simulation (`baseline`, `option_a`, `option_b`, `option_b_density`), cross-country audit tables, and static corpus scanner | `tests/test_gh2090_volume_unit_kg_fallback.py` | **new** (read-only audit harness; unimported at runtime so 0 cache hashes move) |

## §3 Definitions & conventions in force

- **Derived food tables** (`food_quantities`, `food_prices`, `food_expenditures`): runtime-derived from `food_acquired`, never registered in `data_scheme.yml` (`STANDING.md §3`).
- **`volume_as_mass=True` default (GH `#231`, `#1990`)**: treats `1 L = 1 kg` on `_FLUID_UNITS` and explicit-volume labels (`Sachet (25 ml)` -> `0.025 kg`). Maintainer ruling under GH `#1990` (`Uganda/_/CONTENTS.org:1581-1605`) keeps this default treatment unchanged pending a separate decision on GH `#2090`.
- **`units='iu'` dimension separation (`lsms_library/_food_iu.py:185-260`)**: reports stated volumes directly in litres (`iu='L'`, `iu_source='exact'`, `Quantity_iu_se=0.0`). `_Reports.evidence()` (`_food_iu.py:194-213`) already notes that `volume_as_mass=False` alone still permits price inference for a litre and explicitly blanks `Expenditure` on `self.volume` rows to stop volume rows from contaminating price inference.
- **Uganda `2019-20` `CEB03C` codes `800/801/802` (`Uganda/_/CONTENTS.org:1542-1605`)**: `800` -> `Sachet (25 ml)`, `801` -> `Sachet (50 ml)`, `802` -> `Sachet (100 ml)` (`443` rows, `62.89 L` total). Under `volume_as_mass=False`, the pooled `unit` fallback produces `0.07317`, `0.12`, and `0.24 kg/sachet` (`165.73 kg` total).
- **Benin decimal-comma volume labels (`Benin/_/CONTENTS.org:4-9`)**: `Bidon de 1,5 L`, `Bidon de 0,5 L` parse as `1.5` and `0.5` under `volume_as_mass=True` and decline seeded `metric` under `volume_as_mass=False`.
- **Senegal volume labels & NSU `Quantity_kg` interaction (`Senegal/_/CONTENTS.org:851-862`, `:1043`, `:1237-1244`, `:2280-2295`)**: `Bouteille de 1,5 L` (`385` rows in 2018-19), `Bouteille de 19 L` (`45` rows in 2018-19; 42 bottled water), `Litre` (kept off NSU table). Where the 2021-22 NSU table supplies `Quantity_kg` (`survey_kg`), `volume_as_mass=False` cannot decline those `2,276` 2018-19 bottle rows (`9,675 kg`), whereas bare `Litre` stays on the price-ratio ladder.
- **Malawi `2019-20` published food conversion factors (`Malawi/_/CONTENTS.org:2316-2319`, `:2487`, `:10486-10492`)**: `5 Litre Bucket(Chigoba)` (`3,233` rows) carries direct `Quantity_kg` (`survey_kg`), while `Litre` (`15,284` rows) and `Millilitre` (`2,064` rows) have no `Quantity_kg` and fall onto price-ratio inference under `volume_as_mass=False`.

## §4 Invariants & assumptions

- Repo-wide invariants per `STANDING.md §4` (no direct DVC CLI, no mutation of `tests/fixtures/`, `pyproject.toml`, `dvc.lock`, `.github/pr_data_shards.json`, pandas 3.0 compliance).
- **Zero served-default / zero cache-hash movement (GH `#2090` guardrail)**: `lsms_library/transformations.py`, `lsms_library/country.py`, `lsms_library/build_transforms.py`, and all country config files remain completely untouched; `lsms_library/_volume_unit_kg_fallback_audit.py` is unimported by every runtime module so `build_transforms_fingerprint()` and every `Country._table_cache_hash()` remain byte-identical.
- **Offline L1 projection scope**: The node-local projected L1 cache holds `Uganda/{2018-19,2019-20}`, `Benin/2018-19`, `Senegal/2018-19`, and `Malawi/2019-20`. Because `Uganda/{2018-19,2019-20}` `sample()` reads `2015-16/Data/gsec1.dta` (`origin_ea`, `Uganda/_/CONTENTS.org:199-203`) and `Benin/2018-19` & `Senegal/2018-19` live `food_acquired` hooks read `2021-22` NSU tables (`Benin/2018-19/_/data_info.yml:242-246`, `Senegal/_/CONTENTS.org:1230`), wave-level evaluation uses `Wave.food_acquired()` for Uganda and Malawi and pre-NSU `ehcvm.food_acquired_ehcvm` on the held 2018-19 `s07b` files for Benin and Senegal (explicitly noted in the report).
- **Dual mass/volume labels** (e.g. Uganda `Packet(1/2lt / 1/2kg)`): `_parse_explicit_metric(..., volume_as_mass=False)` still returns `0.5` from the mass token, so `explicit_volume_litres` correctly excludes them (`None`).

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Baseline `volume_as_mass=False` ladder & rung provenance | **reuse** `transformations.food_kg_factors` | Exact runtime behavior; zero drift from served ladder |
| Exact litre quantities (`units='iu'`) | **reuse** `_food_iu.annotate_reported` / `explicit_unit` | Canonical dimension-aware volume reader (`_food_iu.py`) |
| Policy Option A / Option B / Option B+density counterfactuals | **new** in `_volume_unit_kg_fallback_audit.py` | Pure read-only counterfactual simulator required by GH `#2090` prior to maintainer ruling; kept unimported so served code and cache hashes do not move |
| Cross-country static volume-label scan | **new** in `_volume_unit_kg_fallback_audit.py` | Reads `categorical_mapping.org` `u` tables via existing `df_from_orgfile` + `countries_root` |

## §6 Open questions for the human (Tier-C maintainer ruling, GH `#2090`)

1. **When a caller passes `volume_as_mass=False` to `food_quantities()` / `food_kg_factors()` / `food_prices()`, what should happen to explicit-volume unit labels (`_FLUID_UNITS` and `_parse_explicit_metric`-volume-only containers) that lack a direct `survey_kg` or explicit `unit_kg` override?**
   - **Option A (Recommended)**: Decline all price-inferred kg rungs (`item_unit`, `item_unit_tight`, `item_unit_nonpurchase`, `unit`, `unit_nonpurchase`) on explicit-volume units under `volume_as_mass=False` -> resolve to `none` (carried in native units under `units='kgs'`; exact litres preserved under `units='iu'`). Direct `survey_kg` (e.g. Malawi `5 Litre Bucket(Chigoba)`, EHCVM NSU weights) and explicit `unit_kg` declarations remain honoured.
   - **Option B (Pooled-rung block only)**: Forbid only cross-item pooled `unit` / `unit_nonpurchase` fallbacks on explicit-volume units while keeping `(j, u)` item-specific price inference — eliminates Uganda oil sachets (`2.40–2.93 kg/L`) and Senegal `Bouteille de 19 L` (`0.020 kg/L`), but leaves `(j, u)` small-pack retail markups and density distortions active (`0.04–1.83 kg/L` in Uganda, `0.09–3.7+ kg/L` in Malawi).
   - **Option B+Density**: Decline price inference and optionally apply a curated item-specific physical density table (e.g. edible oil `0.92 kg/L`, milk `1.03 kg/L`) — requires curating and maintaining cross-country item density mappings.
   - **Status quo**: Keep current `volume_as_mass=False` fallback to price ratios (documents the caveat without changing behavior).

---
### Phase 3 — verification

- `explicit_volume_litres` / `explicit_volume_mask` (`lsms_library/_volume_unit_kg_fallback_audit.py`) — OK (anchored on §2, §4): delegates directly to `transformations._FLUID_UNITS`, `transformations.KNOWN_METRIC`, and `transformations._parse_explicit_metric`; excludes dual mass/volume labels and currency units.
- `simulate_volume_fallback_policy` / `simulate_food_quantities_policy` (`lsms_library/_volume_unit_kg_fallback_audit.py`) — OK (anchored on §2, §4, §5): delegates to `transformations.food_kg_factors` and `_apply_kg_conversion` without modifying `transformations.py` or runtime imports; 0 cache hashes moved.
- `audit_explicit_volume_units` / `scan_corpus_explicit_volume_units` (`lsms_library/_volume_unit_kg_fallback_audit.py`) — OK (anchored on §2, §3, §5): reuses `_food_iu.annotate_reported`, `df_from_orgfile`, and `countries_root`.
- `tests/test_gh2090_volume_unit_kg_fallback.py` — OK (anchored on §1, §3, §4): offline well-supported price-ratio regression tests + `@pytest.mark.requires_s3` held L1 tests pinning Uganda `2019-20` oil sachets and cross-country explicit-volume tables, with zero `pytest.skip`.

# Prior-Art Ledger — GH #2132: EHCVM Meat Bone-In (`103`/`104`) vs Boneless (`140`/`141`) Units Audit

> Per-task ledger inheriting the repo §0 standing baseline in `STANDING.md`.
> Cite `STANDING.md`, `CLAUDE.md`, `lsms_library/data_info.yml`, and country
> `CONTENTS.org` files rather than duplicating them.

**Search tier used:** ripgrep + git floor (gitnexus was not used).

## §1 Task, restated
Audit the four EHCVM meat-cut unit codes — `103` (*Avec os au Kg*, bone-in by the
kg), `104` (*Avec os au/en tas*, bone-in by the heap), `140` (*Sans os au Kg*,
boneless by the kg), and `141` (*Sans os au tas*, boneless by the heap) — across
`Burkina_Faso`, `Mali`, and `Niger` (`2018-19` and `2021-22`) plus all eight
EHCVM countries' `categorical_mapping.org` `u` tables (`ehcvm_units.org` and
country `_/categorical_mapping.org`). Deliver a read-only, build-isolated audit
module (`lsms_library/_ehcvm_meat_unit_cut_audit.py`) and paired synthetic +
held-data tests (`tests/test_gh2132_ehcvm_meat_unit_cuts.py`) that:

1. Verify native Stata value labels (`s07bq03b`, `s07bq07b`, and NSU weight
   tables) and how each EHCVM country's `u` table folds or preserves `103`,
   `104`, `140`, and `141` into served `food_acquired.u`.
2. Reproduce the Section 7B opposing-cut mismatch census across the six held
   country-waves after `#1707` (Mali 2018-19 no-`vague` rice ration) and `#2054`
   (Burkina Faso 2021-22 panel `9999` bills) exclusions (`58` switches with
   positive purchased remainder / `13` both-heaps `104 <-> 141` / `7` both-heaps
   passing `#1452` NSU physical checks), confirming `#876` (`ehcvm.unit_match`)
   leaves all `58` unvalued (`Expenditure` NA).
3. Compare bone-in and boneless price per kg (FCFA/kg) and weight per heap
   (g/heap) on paid meat purchases, and list where the `Tas` / `Kg` display fold
   can pool the cuts: `food_acquired`,
   `food_prices(units='unitvalue')`, `food_acquired_valued(..., 'purchase_gap_median' / 'median_price')`,
   `food_kg_factors`, and `Metrology` without mutating any served table or
   moving any cache hash.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `food_audit.screen_last_purchases` | `lsms_library/food_audit.py:839` | Source-grain Section 7B screen computing `purchased_remainder`, `paid`, `valued_876`, `cut_switch`, `both_heaps` on codes + build unit labels | `tests/test_food_audit_last_purchase.py` | **reuse** |
| `food_audit.last_purchase_screen` | `lsms_library/food_audit.py:1066` | Runs `screen_last_purchases` across an EHCVM country's Section 7B files via `get_dataframe` | `tests/test_food_audit_last_purchase.py` | **reuse** |
| `food_audit.ehcvm_unit_weight_spread` / `unit_weight_spread` | `lsms_library/food_audit.py:1115`, `:1176` | Computes NSU cell spread (`several_scales`) and graded size monotonicity (`size_order == 'inverted'`) | `tests/test_food_audit_last_purchase.py` | **reuse** |
| `food_audit.BONE_IN_UNIT_CODES`, `BONELESS_UNIT_CODES`, `MEAT_HEAP_UNIT_CODES` | `lsms_library/food_audit.py:765-767` | Canonical `(103, 104)`, `(140, 141)`, `(104, 141)` tuples | `tests/test_food_audit_last_purchase.py` | **reuse** |
| `ehcvm.unit_match` / `derive_ehcvm_purchase_value` | `lsms_library/ehcvm.py:390`, `:406` | `#876` native unit+size equality and 7-day purchase value derivation | `tests/test_ehcvm_7day.py` | **reuse** |
| `ehcvm.served_unit_labels` / `carry_unit_size` | `lsms_library/ehcvm.py:306`, `:323` | Applies read-time country `u` mapping before appending `#1224` size suffix | `tests/test_ehcvm_7day.py`, `tests/test_ehcvm_unit_size.py` | **reuse** |
| `ehcvm._nsu_read` / `NSU_TABLES` / `derive_nsu_kg_factor` | `lsms_library/ehcvm.py:1005`, `:1184`, `:1491` | `#1452` NSU national weight lookup by native `(product, unit, size)` code (with 2018-19 product crosswalk) | `tests/test_ehcvm_unit_weights.py` | **reuse** |
| `transformations.food_kg_factors` | `lsms_library/transformations.py:2827` | Food kg conversion ladder (`survey_kg` > `metric` > `item_unit` > `unit` > `none`) | `tests/test_food_kg_*.py` | **reuse** |
| `transformations.food_prices_from_acquired` | `lsms_library/transformations.py:5560` | Derives `unitvalue`, `kgvalue`, `unitprice`, `kgprice` from `food_acquired` | `tests/test_food_prices*.py` | **reuse** |
| `transformations.food_acquired_valued` | `lsms_library/transformations.py:3893` | Imputes `purchase_gap_median` and `median_price` on `(t, [geo,] j, u)` cells | `tests/test_food_valuation*.py` | **reuse** |
| `metrology._fit_food._native_units` | `lsms_library/metrology/_fit_food.py:130` | Keys Metrology food price/conversion catalogues on served `food_acquired.u` | `tests/test_metrology*.py` | **cite / observe** |
| `lsms_library/_ehcvm_meat_unit_cut_audit.py` | (new) | Read-only GH #2132 audit orchestration: `#1707`/`#2054` exclusions, `#1452` physical-check gating on `cut_switch`/`both_heaps`, 8-country `u`-table folding audit, empirical cut price/weight gap, a `Tas`-fold tabulation the runner does not call | `tests/test_gh2132_ehcvm_meat_unit_cuts.py` | **new** (orchestration/diagnostics composing reused primitives; unimported by builders) |

## §3 Definitions & conventions in force
- **Sanctioned IO and cache invariants**: per `STANDING.md §2` & `§4` (`get_dataframe`, `get_categorical_mapping`, `countries_root()`, zero direct `pd.read_stata`/`pyreadstat`/DVC CLI, zero cache-hash movement).
- **EHCVM Section 7B two-window valuation (GH #876)**: `lsms_library/ehcvm.py:16-107`, `Mali/_/CONTENTS.org:1798-1884`, `Burkina_Faso/_/CONTENTS.org:6431-6525`, `Niger/_/CONTENTS.org:6922-6933`. `unit_match` runs on native `s07bq03b/c` vs `s07bq07b/c` labels (after wave formatters) before `categorical_mapping.org` display folding; any mismatch leaves `Expenditure` NA.
- **EHCVM unit codebook (`ehcvm_units.org`)**: `lsms_library/categorical_mapping/ehcvm_units.org:21-22,57-58` defines `103 = Avec os au Kg`, `104 = Avec os en tas`, `140 = Sans os au Kg`, `141 = Sans os au tas` (`100 = Kg`, `126 = Morceau`, `143 = Tas`).
- **EHCVM unit size in `u` (GH #1224)**: `lsms_library/ehcvm.py:109-125`; `carry_unit_size` maps bare `u` through `served_unit_labels` before appending ` (<Size>)`, keeping exact metric labels (`Kg`, `Litre`) bare.
- **EHCVM NSU unit weights (GH #1452)**: `lsms_library/ehcvm.py:127-189`, `NSU_TABLES`. Lookup is by native `(product, unit, size)` code (`s07bq01`, `s07bq03b`, `s07bq03c`), except exact metric served labels (`Kg`, `Litre`) skip the table (`derive_nsu_kg_factor` returns NaN, leaving them to the `metric` layer at 1.0 kg).
- **Physical checks on NSU heap weights (GH #1452 / #2131)**: `food_audit.ehcvm_unit_weight_spread` flags cells with `several_scales` (`max_g / min_g >= 10`) and `(product, unit)` pairs with `size_order == 'inverted'` (a smaller graded size weighs more than a larger graded size). A `both_heaps` (`104 <-> 141`) switch passes the `#1452` physical check when both sides have finite NSU weights, neither side has `several_scales`, and neither side has `size_order == 'inverted'`. Weights and flags are read through `ehcvm._nsu_walk`, the build's product walk; codes are never matched by number. A cell with no weight, no flag or no walked product is unknown, not a pass (`0` of the `13`). Until 2026-12-31 the module rebuilt a second walk from labels alone: no count moved (`58 / 13 / 7`), but it reached products the weight table does not weigh (Burkina Faso 2018-19 product `33`).
- **Wave exclusions**: `#1707` (`Mali/2018-19/_/mapping.py:72-157`: `3,357` no-`vague` rice-ration records) and `#2054` (`Burkina_Faso/2021-22/_/mapping.py`: `2` panel `s07bq08 == 9999` bills).
- **Factual discrepancy discovered in `Burkina_Faso/_/CONTENTS.org:6519-6522`**: `CONTENTS.org` states Burkina Faso's `u` table "serves both heaps as `Tas` ... 753 consumption lines in 2018-19, 1,249 in 2021-22". In reality, Burkina Faso `2018-19` decodes unlabelled code `104` via `ehcvm_units.org:22` to `Avec os en tas`, which misses `Burkina_Faso/_/categorical_mapping.org:369` (`Avec os au tas -> Tas`), so `2018-19` serves `104` un-folded as `Avec os en tas (Petit/Moyen/Grand)` (`756` served rows) while folding `141` (`Sans os au tas`) into `Tas (<Size>)` and folding both `104` and `141` in `2021-22`. Corrected in a dated `CONTENTS.org` entry; the older entry is left as written.

## §4 Invariants & assumptions
- All `STANDING.md §4` invariants apply.
- **Build-closure isolation**: `_ehcvm_meat_unit_cut_audit.py` MUST NOT be imported by any build-path module (`country.py`, `ehcvm.py`, `transformations.py`, `build_transforms.py`, `_build_registry.py`, or any `countries/**/*.py`), MUST NOT register any `@build_transform`, and MUST leave all `Country._table_cache_hash` and `Wave._input_hash` values unchanged (`0` cache hashes moved).
- **No hardcoded 64-hex cache hashes in tests**: hash stability is verified via AST import scan, `_BUILD_TRANSFORMS` non-registration, and deterministic 64-hex hash computation.
- **No served mutations**: `ehcvm_units.org`, country `categorical_mapping.org`, `food_acquired`, `food_prices`, and `food_quantities` are untouched; changing `u` labels or cross-unit valuation is a Tier-C maintainer decision.
- **Encoding**: always pass `encoding="utf-8"` to `Path.read_text`.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Section 7B cut-switch & `#876` flags (`cut_switch`, `both_heaps`, `valued_876`, `purchased_remainder`) | **reuse** `food_audit.screen_last_purchases` / `last_purchase_screen` | Already implements `#876` label-based `unit_match`, `purchased_remainder`, and `cut_switch`/`both_heaps` flags |
| NSU spread & graded size monotonicity (`several_scales`, `size_order`) | **reuse** `food_audit.ehcvm_unit_weight_spread` / `unit_weight_spread` | Exact `#1452`/`#2131` physical-check definitions already tested |
| Wave-aligned NSU weights (including 2018-19 product crosswalk) | **reuse** `ehcvm._nsu_read` | Canonical `#1452` weight lookup with 2018-19 label crosswalk |
| Served `u` mapping lookup per country | **reuse** `ehcvm.served_unit_labels` | Applies exact `Country._apply_categorical_mappings` read-time `u` table |
| Downstream food prices, kg factors, and median-price imputation | **reuse** `transformations.food_prices_from_acquired`, `food_kg_factors`, `food_acquired_valued` | Canonical downstream consumers per `STANDING.md §2` & `§5` |
| GH #2132 audit orchestration (physical-check gating, 8-country `u` fold audit, cut price/weight gap, `Tas`-fold pooling diagnostics) | **new** `lsms_library/_ehcvm_meat_unit_cut_audit.py` | Composes the reused primitives read-only outside all build closures |

## §6 Open questions for the human (Tier-C maintainer decisions)
1. **Unfolding `u` in `Mali` and `Burkina_Faso`**: Should `Mali/_/categorical_mapping.org` and `Burkina_Faso/_/categorical_mapping.org` stop folding `103/104/140/141` onto `Kg`/`Tas` and serve distinct cut labels (matching `Benin`, `CotedIvoire`, `Niger`, and `Togo` — e.g. `Avec os au Kg`, `Sans os au Kg`, `Avec os au tas (<Size>)`, `Sans os au tas (<Size>)`)? Note: also fixes Burkina Faso 2018-19's accidental `Avec os en tas` vs 2021-22's `Tas` wave break, and stops `food_prices(units='unitvalue')`, `purchase_gap_median`, `median_price`, `food_kg_factors` (pre-EHCVM fallback), and `Metrology` from pooling bone-in and boneless meat; costs a Mali + Burkina Faso food cache re-warm, and requires `103`/`140` metric-weight handling (`1.0 kg` vs Niger's NSU `0.853 kg` on product 31 offal).
2. **Cut-compatibility guard for any future cross-unit `#876` valuation (`#1985`)**: Should any future cross-unit valuation explicitly refuse opposing cuts (`{103, 104}` vs `{140, 141}`), even for the `7` both-heaps rows that pass `#1452` physical checks, given that prices by cut differ by country and by how the meat is bought? Boneless over bone-in, median ratio within product × Region|Rural (× size) cells: per kg bought by the kg `1.000`, `1.111` (Burkina Faso 2018-19, 2021-22), `1.000`, `1.000` (Mali), `1.200`, `1.045` (Niger); per weighed kg of heap `1.235`, `1.300`, `1.079`, `1.323`, `0.914`, `0.935`.

---
### Phase 3 — verification (fill at task end)
Anchored check against §§2–5:

- `lsms_library/_ehcvm_meat_unit_cut_audit.py::classify_meat_unit_cut` — `OK (anchored on §2/§3)`: maps EHCVM unit codes against reused `food_audit.BONE_IN_UNIT_CODES` (`103`, `104`) and `BONELESS_UNIT_CODES` (`140`, `141`).
- `lsms_library/_ehcvm_meat_unit_cut_audit.py::detect_cut_switches` & `summarize_cut_switches` — `OK (anchored on §2/§5)`: delegates Section 7B `#876` and `cut_switch`/`both_heaps` screening directly to `food_audit.screen_last_purchases`, layers `#1707`/`#2054` exclusions and `#1452` `unit_weight_spread` physical-check gating (`several_scales`, `size_order == 'inverted'`), through `annotate_cut_switches`, which `audit_country_wave` shares.
- `lsms_library/_ehcvm_meat_unit_cut_audit.py::audit_unit_label_folding` & `audit_all_ehcvm_u_tables` — `OK (anchored on §2/§3)`: reuses `ehcvm.served_unit_labels` across all eight `ehcvm.EHCVM_COUNTRIES` and surfaces Burkina Faso 2018-19's `Avec os en tas` vs `Avec os au tas` folding asymmetry.
- `lsms_library/_ehcvm_meat_unit_cut_audit.py::measure_cut_price_and_weight_gap` — `OK (anchored on §1/§3)`: pure computation of unpaired and same-stratum paired bone-in vs boneless FCFA/kg and FCFA/heap gaps using `ehcvm._nsu_read` weights.
- `lsms_library/_ehcvm_meat_unit_cut_audit.py::assess_tas_fold_pooling` — `OK (anchored on §2/§5)`: reuses `transformations.food_prices_from_acquired`, `food_kg_factors`, and `food_acquired_valued` to tabulate by served `u`. Run on synthetic frames in the tests; a folded frame no longer holds the cut, so on served data it cannot attribute a price to one.
- `lsms_library/_ehcvm_meat_unit_cut_audit.py::audit_country_wave` & `run_meat_cut_audit` — `OK (anchored on §2/§4)`: sanctioned IO only (`food_audit.last_purchase_screen`, `ehcvm_unit_weight_spread`, `ehcvm._nsu_read`, `local_tools.get_categorical_mapping`, `Country`), unimported by all builders (`0` cache hashes moved).
- `tests/test_gh2132_ehcvm_meat_unit_cuts.py` — `OK (anchored on §4)`: offline synthetic unit tests + static 8-country config tests + AST/`_BUILD_TRANSFORMS`/deterministic-64-hex build-closure isolation + `@pytest.mark.requires_s3` held-data L1 tests verified directly against node-local L1.

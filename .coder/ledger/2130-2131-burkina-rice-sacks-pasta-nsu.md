# Prior-Art Ledger — GH #2130 & #2131 (`Burkina_Faso` Imported-Rice Kilograms-in-Sack-Count & Pasta Medium Packet NSU Scale Split)

> Per-task ledger inheriting the repo §0 baseline in `.coder/ledger/STANDING.md`
> and extending `.coder/ledger/2130-2131-2135-burkina.md`.

**Search tier used:** ripgrep + git (floor; local read-only inspection of `lsms_library/` and `Burkina_Faso/_/CONTENTS.org`).

## §1 Task, restated
Audit and pin two read-only `Burkina_Faso` EHCVM Section 7B / NSU diagnostics without mutating served `food_acquired`, `food_quantities`, `food_expenditures`, or `food_prices` (zero `Burkina_Faso` cache hashes moved):

1. **GH #2130** (`Burkina_Faso` `2021-22` Panel with `#2054` exclusion applied, and Cross-Section kept separate): verify the `14` imported-rice (`s07bq01 == 3`) last purchases where `s07bq07a` equals the sack marking (`25 kg` code `136`, `50 kg` code `138`) against disjoint same-`(component, vague, grappe)` kilogram peers (`2,939` eligible peers; `371` eligible kg-to-sack comparisons; `185` with `>= 3` peers) and contrast them with the `178` ordinary sack counts with `>= 3` peers (`177 / 178` within `2x` as sacks, `1 / 178` as kg); extend the sized-container screen across `2018-19` and `2021-22`; and cross-check INSD's `ehcvm_conso` (`modep == 1`, `depan`) on those rows.
2. **GH #2131** (`Burkina_Faso` `2021-22` `ehcvm_nsu_bfa2021.dta` & `2018-19`/`2021-22` Section 7B): verify the bimodal `Pâtes alimentaires` / `Paquet (Moyen)` cell (`codpr=20, uniteID=129, tailleID=2`: `26` strata spanning `200 g .. 10,000 g`, median `225.25 g`, quartiles `200` and `7,281.25 g`, `9 / 26 > 1 kg`, `5 / 26` strata with `medium > large`); reproduce the `2018-19` `7`-row cross-unit valuation sensitivity (`578,912 XOF` national-median ratio, `239,709 XOF` stratum-matched ratio, `10,200 XOF` small-packet median vs `12,106 XOF` INSD `ehcvm_conso`); audit how served `food_acquired` / `food_kg_factors` currently applies `0.22525 kg` to `Paquet (Moyen)` in `2018-19` and `2021-22`; and screen the entire `1,266`-cell Burkina NSU table for multi-scale dispersion (`max/min >= 10` or `IQR/median >= 3`) and size inversions (`medium > large` / national inversion).

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `screen_last_purchases`, `last_purchase_screen`, `section_7b_unit_labels`, `_stated_measure` | `lsms_library/food_audit.py:855-1114` | Source-grain EHCVM Section 7B screens (`count_equals_marking`, `high_unit_value`, `valued_876`, peer kg/litre medians for flagged rows) | `tests/test_food_audit_last_purchase.py` | reuse |
| `unit_weight_spread`, `ehcvm_unit_weight_spread` | `lsms_library/food_audit.py:1120-1201` | Per-`(product, unit, size)` NSU quantiles, `several_scales` (`scale_ratio >= 10`), `size_order`, `strata_medium_over_large` | `tests/test_food_audit_last_purchase.py` | reuse |
| `NSU_TABLES`, `NSU_TABLE_WAVE`, `nsu_unit_weights`, `derive_nsu_kg_factor`, `nsu_product_crosswalk` | `lsms_library/ehcvm.py:990-1260` | National-median NSU weight lookup (`poids_moyen` in grams / `1000.0`) and 2018-19 label crosswalk | `tests/test_ehcvm_unit_weights.py` | reuse |
| `derive_ehcvm_purchase_value`, `food_acquired_ehcvm`, `unit_match` | `lsms_library/ehcvm.py:555-760` | `#876` matched-unit-and-size 7-day purchase valuation; leaves cross-unit lines NA | `tests/test_ehcvm_7day.py` | reuse (unchanged) |
| `food_kg_factors` | `lsms_library/transformations.py` | Computes `KgFactorSource` (`survey_kg`, `metric`, `item_unit`, `unit`) on `food_acquired` | `tests/test_ehcvm_unit_weights.py` | reuse |
| `get_dataframe`, `get_categorical_mapping`, `countries_root` | `lsms_library/local_tools.py`, `lsms_library/paths.py` | Sanctioned DVC/local IO and country-root resolution | `STANDING.md §2` | reuse |
| `_burkina_rice_pasta_nsu_audit` | `lsms_library/_burkina_rice_pasta_nsu_audit.py` | Read-only audit helpers combining `food_audit`, `#2054` Panel filter, all-row peer control evaluation (ordinary sack counts + `count_equals_marking`), `ehcvm_conso` comparison, `IQR/median` NSU dispersion guard, `2018-19` pasta 3-method valuation sensitivity, and served `Paquet (Moyen)` exposure audit | `tests/test_gh2130_2131_burkina_rice_pasta_nsu.py` | new (unimported by builders) |

## §3 Definitions & conventions in force
- **Canonical schema & derived food tables**: per `STANDING.md §3` and `lsms_library/data_info.yml`.
- **Two-window matched-unit valuation (`#876`)**: `Burkina_Faso/_/CONTENTS.org` ("2026-09-12 -- `food_acquired`: one row, two windows (GH #876)", lines 1745–1845) and `lsms_library/ehcvm.py:14-102`. Purchased quantity is `(s07bq03a - s07bq04 - s07bq05).clip(lower=0)`; `Expenditure` requires matching unit and size (`unit_match`) and never converts across units using NSU weights.
- **2021-22 Panel `#2054` exclusion**: `Burkina_Faso/_/CONTENTS.org` ("2026-12-16 — panel last-purchase bills equal to 9,999 (GH #2054, #1983)", lines 6153–6245) and `Burkina_Faso/_/missing_codes.yml:8-19`. Exact `s07bq08 == 9999` is unavailable for pricing on the Panel component only; `food_audit.last_purchase_screen` reads `missing_codes=False` (native stored bytes), so `#2130` peer/comparison audits apply the `#2054` Panel filter explicitly before forming the `2,939` rice kg peers.
- **2021-22 two-component split (`#1276`) & sack label alignment (`#1965`)**: `Burkina_Faso/_/CONTENTS.org` lines 5846–5955, 6380–6435; `2021-22/_/mapping.py:29-42, 65-185`. Panel (`Data/Panel/`) and Cross-Section (`Data/Cross_Section/`, `CS_`-prefixed) are kept separate at source grain; `LastPurchaseUnitCode` aligns `Sac (25kg)` / `Sac (50kg)` to `Sac (25 Kg)` / `Sac (50 Kg)`.
- **NSU national unit weights (`#1452`, `#2086`)**: `Burkina_Faso/_/CONTENTS.org` lines 1723–1743, 3947–3990; `lsms_library/ehcvm.py:1010-1120`. `Panel/ehcvm_nsu_bfa2021.dta` uses `poids_moyen` (grams, because `poids_moyen`/`poids_median` labels are swapped in the file), national median across strata, linked to `2018-19` by product label (`2018-19` product `16` -> `2021-22` product `20`).
- **Existing Section 7B screens (`#2130`, `#2131`, `#2132`, `#2135`)**: `Burkina_Faso/_/CONTENTS.org` lines 1652–1743, 6437–6560; `.coder/ledger/2130-2131-2135-burkina.md`.

## §4 Invariants & assumptions
- All repo-wide invariants in `STANDING.md §4` (sanctioned `get_dataframe` IO only, `countries_root()`, pandas 3.0 compliance).
- **Zero build/cache coupling**: `lsms_library/_burkina_rice_pasta_nsu_audit.py` MUST NOT be imported by any country module, wave `mapping.py`, `country.py`, `ehcvm.py`, `transformations.py`, or `build_transforms.py`, and registers zero `@build_transform` hooks. All `Burkina_Faso` `Country._table_cache_hash` and `Wave._input_hash` values remain unchanged.
- **No mutation of served food values**: Both `#2130` and `#2131` preserve original unit codes, counts, bills, and `#876`/`#1452` served values; all outputs are read-only diagnostics.
- **2021-22 component separation**: Never pool Panel and Cross-Section households into the same `(vague, grappe)` peer cell; always group by `(component, vague, grappe)` and exclude the household's own `(grappe, menage)`.
- **No 2014 wave dependency in served pasta audit**: Calling `Country('Burkina_Faso').food_quantities(waves=...)` triggers `#1487` cross-wave pooling over `2014`; auditing served `2018-19` / `2021-22` `Paquet (Moyen)` weights directly on `food_acquired(waves=['2018-19', '2021-22'])` + `transformations.food_kg_factors(...)` stays strictly within `2018-19` and `2021-22` and reads exact `survey_kg` (`0.22525 kg`).
- **Privacy**: Aggregate counts and ratios only in tracked files; never embed real household identifiers (`grappe`, `menage`, `hhid`) in ledgers, docs, or tests.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Source-grain Section 7B screen (`paid`, `recent`, `purchased_remainder`, `valued_876`, `count_equals_marking`, `high_unit_value`) | reuse `food_audit.last_purchase_screen` / `screen_last_purchases` | Already tested and matches `#1965` formatting and `#876` remainder accounting |
| Per-cell NSU spread (`rows`, `min_g`, `q25_g`, `median_g`, `q75_g`, `max_g`, `scale_ratio`, `several_scales`, `size_order`, `strata_medium_over_large`) | reuse `food_audit.unit_weight_spread` / `ehcvm_unit_weight_spread` | Already tested and matches `ehcvm.nsu_unit_weights` |
| All-row rice kg-to-sack peer audit (`14` flagged vs `178` ordinary controls with `#2054` Panel filter) & `ehcvm_conso` reconciliation | new in `_burkina_rice_pasta_nsu_audit.py` | `food_audit.screen_last_purchases` only computes `peer_measure_price` on `count_equals_marking` rows and reads `missing_codes=False` (leaving `#2054` in peers); the `#2130` control comparison and `ehcvm_conso` check need all `371` rows with `#2054` applied |
| NSU `IQR/median >= 3` dispersion guard, `2018-19` pasta 3-method valuation sensitivity (`578,912 / 239,709 / 10,200 XOF`), and served `Paquet (Moyen)` carton vs single-packet audit | new in `_burkina_rice_pasta_nsu_audit.py` | Extends `food_audit.unit_weight_spread` without touching any build-closure module |
| Served `KgFactorSource` check for `Paquet (Moyen)` | reuse `transformations.food_kg_factors` | Canonical kg ladder implementation |

## §6 Open questions for the human
- **Tier-C cross-unit valuation guard (future `#1985` / cross-unit `#876` extension)**: should any future cross-unit valuation automatically (a) refuse/quarantine rows where `count_equals_marking` holds and peer kg price corroborates kg-scale entry (rather than blanket unit remapping, which would corrupt `177 / 178` ordinary sack counts), and (b) refuse cross-unit NSU weight transfers whenever either source or target NSU cell triggers the multi-scale/inversion guard (`scale_ratio >= 10` or `IQR/median >= 3` or `medium > large` in any stratum) or the buyer's last-purchase unit value flags `high_unit_value` (`>= 10x` cell median)?
- **Burkina `2018-19` `2` served carton-priced `Paquet (Moyen)` rows (`3,000` and `8,000 XOF`)**: both currently receive `0.22525 kg` under `#1452` (`2.48 kg` total against `83,000 XOF`, `21.1%` of served `2018-19` `Paquet (Moyen)` expenditure). Keeping `0.22525 kg` matches `402 / 404` (`2018-19`) and `684 / 684` (`2021-22`) single-packet rows; whether to flag or withhold NSU weights on high-unit-value rows remains a maintainer policy decision.

---
### Phase 3 — verification
- `lsms_library/_burkina_rice_pasta_nsu_audit.py::screen_rice_kg_in_sack_2021` — `OK (anchored on §2, §3, §4, §5)`: reuses `food_audit` Section 7B screen columns, applies Panel `#2054` exclusion before peer computation, computes disjoint same-`(component, vague, grappe)` peer medians for all `371` eligible kg-to-sack comparisons (`14` flagged vs `178` ordinary controls with `>= 3` peers), and never mutates inputs.
- `lsms_library/_burkina_rice_pasta_nsu_audit.py::audit_burkina_rice_kg_in_sack_2021` — `OK (anchored on §2, §3, §4)`: sanctioned `get_dataframe` IO only; reconciles all `14` flagged rows and `178` ordinary controls against `ehcvm_conso_bfa2021.dta` (`modep == 1`).
- `lsms_library/_burkina_rice_pasta_nsu_audit.py::audit_burkina_sized_unit_markings` — `OK (anchored on §2, §5)`: reuses `food_audit.last_purchase_screen` and `food_audit._stated_measure` across `2018-19` and `2021-22`; documents Burkina's container unit codebook (`135–138` sacs, unnumbered `106 Bidon` / `113 Bouteille`, and `259–261` cartons).
- `lsms_library/_burkina_rice_pasta_nsu_audit.py::screen_nsu_multiscale_cells` — `OK (anchored on §2, §5)`: wraps `food_audit.unit_weight_spread` and adds `iqr_over_median >= 3.0` and stratum-level `medium > large` composite guards without duplicating median/quantile logic.
- `lsms_library/_burkina_rice_pasta_nsu_audit.py::pasta_cross_unit_valuation_sensitivity` — `OK (anchored on §3, §4, §5)`: reproduces the `2018-19` `7`-row pasta sensitivity (`578,912.32 / 239,709.33 / 10,200.00 XOF`) and checks `ehcvm_conso_bfa2018.dta` (`12,105.83 XOF`).
- `lsms_library/_burkina_rice_pasta_nsu_audit.py::audit_burkina_served_pasta_medium` — `OK (anchored on §2, §4, §5)`: reuses `transformations.food_kg_factors` on `2018-19` and `2021-22` `food_acquired` (`492` and `901` rows, `0.22525 kg` via `survey_kg`, `2` carton-priced in `2018-19` and `0` in `2021-22`) with zero build-closure coupling.
- `tests/test_gh2130_2131_burkina_rice_pasta_nsu.py` — `OK (anchored on §4)`: offline synthetic unit tests, AST/registry build-closure isolation proof (zero hardcoded hashes), and `@pytest.mark.requires_s3` held-data assertions verified directly against local L1.

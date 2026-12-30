# Prior-Art Ledger — #1976 Burkina Faso harvest sized containers (`Sac gros`, `Sac moyen`, `Tine`)

> Per-task ledger. Inherits `STANDING.md` (§0). Pre-states the out-of-sample
> evaluation protocol and acceptance bar BEFORE scoring `2021-22` held data or
> running the R32 valuation cross-check.

**Search tier used:** ripgrep + git at `7742cbcd4` (`github/development` `3914a96f4`).

## §1 Task, restated

Complete the Tier-C pre-ruling empirical audit required by GH `#1976` for
`Burkina_Faso.crop_production` (`2018-19` and `2021-22` EHCVM waves) on the
three unconverted sized harvest containers — `Sac gros` (code 6), `Sac moyen`
(code 5), and `Tine` (code 4), leaving `Autres (à préciser)` (code 7) out of
scope — without changing any served value or moving any Burkina Faso cache hash.
Deliverables:

1. Baseline census of served `crop_production` / `harvest_kg` / `yield_kg` and
   `2014` EMC `Y09C` vs `Y09A` audit (separating per-unit reports from
   line-total entries and measuring crop heterogeneity).
2. Pre-stated out-of-sample evaluation of `2014` nominal (`100 / 50 / 20 kg`)
   and crop-by-unit medians against `2021-22` (`Panel` and `Cross_Section`,
   separately and combined) `s16d` sales kg-per-unit (`s16dq05c / s16dq05a`) and
   `s16c` harvest-to-date kg-per-unit (`s16cq16c / s16cq16a`), stratified by
   crop and product state, diagnosing the `s16c` vs `s16d` gap (`Tine` `12.5` vs
   `20`, `Sac gros` `90` vs `100`).
3. R32-style sale valuation cross-check by unit and crop in `2018-19` (`s16c`)
   and `2021-22` (`Panel` & `Cross_Section` `s16d`) against each wave-crop's
   `Kilogramme`-unit sale valuation.
4. Impact simulation on served `harvest_kg` and `yield_kg` under (a) current
   unconverted, (b1) nominal `100 / 50 / 20 kg`, and (b2) crop/state-conditioned
   or valuation-corroborated weights.
5. Unimported audit module `lsms_library/_burkina_harvest_container_audit.py`,
   `Burkina_Faso/_/CONTENTS.org` documentation, offline + `@pytest.mark.requires_s3`
   tests in `tests/test_gh1976_burkina_harvest_containers.py`, and a narrowed
   Tier-C maintainer ruling draft.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `adapt_emc_crops`, `emc_crop_lines` | `lsms_library/countries/Burkina_Faso/2014/_/mapping.py:666,725` | 2014 EMC crop lines (`Y09A/B/C`, `Y22A/B/C`, `Y23`) | `tests/test_gh824_burkina_2014_crop_production.py` | reuse (read-only) |
| `add_emc_plate_kg`, `EMC_PLATE_KG` | `lsms_library/countries/Burkina_Faso/_/burkina_faso.py:216-265` | `#1963` Plat yorouba (code 3) 2014 EMC crop medians | `tests/test_burkina_faso_2021_crop_kg.py` | precedent only (do not touch) |
| `derive_survey_kg_estimate`, `derive_sold_kg_estimate`, `_s16d_quantity`, `S16D_CODES` | `lsms_library/countries/Burkina_Faso/2021-22/_/mapping.py:631-664` | `#1722` `s16cq16c` / `s16dq05c` total kg and `9999` mask | `tests/test_burkina_faso_2021_crop_kg.py` | mirror rules in audit module |
| `harvest_kg_factors`, `harvest_kg`, `yield_kg` | `lsms_library/transformations.py:7337,8055,8472` | Harvest kg ladder and plot/parcel yield | `tests/test_crop_kg_factor.py` | reuse unchanged (DO NOT edit) |
| `get_dataframe`, `get_categorical_mapping` | `lsms_library/local_tools.py:805` | Sanctioned L1 reader and org mapping reader | yes (`STANDING.md §2`) | reuse |
| `Nigeria` R32 valuation cross-check | `lsms_library/countries/Nigeria/_/CONTENTS.org:7890-7945` | Unweighted median + kg-weighted valuation-implied kg ratio | documented precedent | mirror formula in `_burkina_harvest_container_audit.py` |
| `_burkina_harvest_container_audit.py` | `lsms_library/_burkina_harvest_container_audit.py` | Standalone, unimported empirical audit & simulation module | `tests/test_gh1976_burkina_harvest_containers.py` | **new** (unimported by any runtime builder -> 0 cache hashes move) |

## §3 Definitions & conventions in force

- `STANDING.md` §§3–4; `lsms_library/data_info.yml` (`crop_production`); `lsms_library/countries/Burkina_Faso/_/derivations.yml`.
- `Burkina_Faso/_/CONTENTS.org`:
  - `2026-12-01` (`GH #1722`, lines 4998–5092): `s16cq16c` (harvest-to-date kg total, 108 positive in Panel) and `s16dq05c` (sold kg total, 1,533 positive in Panel after masking `9999` and `0` on sales). Note: in `2018-19`, `s16cq16c` is the **sold product state**, NOT kg.
  - `2026-12-02` (`GH #824`, lines 5243–5388): 2014 EMC `Y09C` / `Y22C` are mostly kg per ONE unit, sometimes line totals (399 harvest lines equal `Y09A * stated_mass` with `Y09A != 1`: 263 `Sac gros (100kg)`, 72 `Sac moyen (50kg)`, 64 `Kg`).
  - `2026-12-11` (`GH #1276`, R34, lines 5846–6057): `2021-22 Cross_Section` `s16c`/`s16d` are held in L1 but NOT served by `crop_production` because of unresolved `9999` entries (`5` in `s16cq16c`, `1` in `s16cq16a`, `14` in `s16dq05c`, `1` in `s16dq05a`).
  - `2026-12-13` (`GH #1963`, lines 6058–6112): unit code 3 (`Plat yorouba`) filled from 2014 EMC crop medians (`n >= 30`, fallback `3 kg`); sacks and tine explicitly deferred to `#1976`.
  - `2026-12-21` (`GH #1559`, lines 6573–6625): opt-in `price_implied=True` rung (off by default); `Autres (à préciser)` refused as catch-all.
  - `2026-12-24` (`GH #2216`, lines 6899–6917): 2014 `Y09C` > 10x from sack stated mass refused (`off_label`, 33 reports).
- Crop physical state ("Etat du produit") coding (`categorical_mapping.org:1051-1058`, `harmonize_crop_condition_ehcvm1`):
  - `1: Epis -> unshelled`, `2: Grain -> shelled`, `3: Décortiqué -> shelled`, `4: Non-décortiqué -> unshelled`, `5: Non concerné -> shell_not_applicable`.
  - Variables: `2018-19` `s16cq12c` (harvest) and `s16cq16c` (sold); `2021-22` `s16cq16d` (harvest-to-date) and `s16dq05d` (sold).
  - Note: `s16cq09` is **seed variety** (`1: Locales`, `2: Améliorées`), NOT crop physical state.

## §4 Invariants & assumptions

- Per `STANDING.md` §4: sanctioned `get_dataframe` only; no DVC CLI; no edits to `transformations.py`, `tests/fixtures/`, `dvc.lock`, `pyproject.toml`, `poetry.lock`, `.github/pr_data_shards.json`.
- **Zero served-value mutation & zero cache-hash movement**: `#1976` is Tier C (ruling pending). No runtime builder, `mapping.py`, `burkina_faso.py`, `categorical_mapping.org`, `data_info.yml`, or `data_scheme.yml` may be modified or import `_burkina_harvest_container_audit.py`.
- **In-tree parquet hygiene**: `find lsms_library/countries -name '*.parquet'` stays empty.

## §5 Pre-Stated Out-of-Sample Protocol & Acceptance Bar (written BEFORE evaluating `2021-22` OOS or R32 valuation)

### Target Units & Calibration Candidates (from `2014` EMC only)
- Target units: `Sac gros` (code 6, nominal `100 kg`), `Sac moyen` (code 5, nominal `50 kg`), `Tine` (code 4, nominal `20 kg`). `Autres (à préciser)` (code 7) is out of scope.
- **(b1) Nominal container medians**: `Sac gros = 100.0`, `Sac moyen = 50.0`, `Tine = 20.0`.
- **(b2) 2014 EMC crop-by-unit medians** (`n >= 30` on positive `Y09A` & `Y09C`, excluding line-total entries where `Y09A > 1`, `Y09C > 1.5 * nominal`, `Y09C / Y09A in [0.5 * nominal, 1.5 * nominal]`, and `Y09C > 250`; fallback to unit nominal median). Measured on `2014` EMC: every supported crop has median `100` for `Sac gros` and `50` for `Sac moyen`; for `Tine`, `Arachide = 16`, `Riz Paddy = 19` (clean) / `20` (raw), `Voandzou = 21`, grains/cowpea/sesame `= 20`.

### Evaluation Populations & Stratification
1. **Test 1A (`2021-22` Sales `s16dq05c / s16dq05a`)**:
   - Samples: `Panel` (`Data/Panel/s16d_me_bfa2021.dta`), `Cross_Section` (`Data/Cross_Section/s16d_me_bfa2021.dta`), and `Combined`.
   - Population: crop records (`s16dq01` non-null, exact duplicates removed) with `s16dq05b in {4, 5, 6}`, `s16dq05a > 0`, `s16dq05c > 0`. Primary excludes `s16dq05a == 9999` and `s16dq05c == 9999` (per `#1722`); raw sensitivity retains CS `9999`s.
   - Per-unit vs total diagnostic: test whether `s16dq05c` ever records a *single unit's* weight (`s16dq05a > 1` and `s16dq05c` within `[0.75x, 1.33x]` of nominal while `s16dq05c / s16dq05a < 0.5 * nominal`).
   - Stratification: overall by container; by crop (`n >= 10`); by sold state `s16dq05d` (native 5-code and folded `unshelled` / `shelled` / `shell_not_applicable`); and by `(crop, state)` for major crops.
2. **Test 1B (`2021-22` Harvest-to-Date `s16cq16c / s16cq16a`)**:
   - Samples: `Panel`, `Cross_Section`, `Combined`.
   - Population: crop lines (`s16cq04` non-null) with `s16cq16b in {4, 5, 6}`, `s16cq16a > 0`, `s16cq16c > 0`, primary excluding `9999` (with raw sensitivity for the 5 CS `s16cq16c == 9999` lines).
   - Stratification: by container, crop, harvest state (`s16cq16d`), and seed variety (`s16cq09`), explicitly diagnosing the `Tine` (`12.5` vs `20`) and `Sac gros` (`90` vs `100`) gap between `s16c` and `s16d`.
3. **Test 2 (R32-Style Sale Valuation Cross-Check, `2018-19` & `2021-22`)**:
   - Samples: `2018-19` (`s16c_me_bfa2018.dta`: `s16cq16a`, `s16cq16b`, `s16cq17`, state `s16cq16c`) and `2021-22` (`Panel`, `Cross_Section`, `Combined` `s16d`: `s16dq05a`, `s16dq05b`, `s16dq06`, state `s16dq05d`, excluding `s16dq05a == 9999`).
   - Benchmark price: per `(wave/component, crop)` median `sale_value / qty_sold` across positive `Kilogramme` (code 1) sales (`n_kg >= 5`; sensitivity `n_kg >= 10` matching Nigeria R32, plus state-matched `(crop, condition)` where both sides have `n >= 5`).
   - Diagnostics per `(unit)` and `(unit, crop)`:
     - `implied_kg_from_price = median(sale_value / qty_sold) / crop_kg_price_median`
     - Line-level ratio `r_i = (sale_value / (qty_sold * w_candidate)) / crop_kg_price_median` (unweighted median, IQR, share in `[0.5x, 2.0x]`)
     - Aggregate kg-weighted ratio `sum(sale_value / crop_kg_price_median) / sum(qty_sold * w_candidate)` (directly comparable to Nigeria R32's `0.43` / `0.19`).

### Pre-Stated Acceptance Bar (for Option (b) universal container conversion)
A container passes for universal nominal conversion if and only if ALL four hold:
1. **OOS sales bias**: `|median(log(obs_kg_per_unit / w_nom))| <= 0.15` (median ratio in `[0.86, 1.16]`) on `2021-22` Combined (and consistent in `Panel` and `Cross_Section`).
2. **OOS sales precision**: share within `[0.75x, 1.33x] >= 70%`, share within `[0.5x, 2.0x] >= 85%`, and median `|log(obs / w_nom)| <= 0.20`.
3. **No unaddressed crop/state structural divergence**: no major crop (`n >= 20` in OOS sales or `>= 10%` of EHCVM harvest lines for that container) and no major physical state (`unshelled` vs `shelled`, `n >= 20`) has median ratio outside `[0.75, 1.25]`. If a crop or state fails this bar systematically, universal nominal FAILS for that container (narrowing the decision to crop/state-conditioned weights or leaving unconverted).
4. **R32 valuation corroboration**: across `2018-19` and `2021-22` Combined, unweighted median valuation ratio in `[0.80, 1.20]` (strict target `[0.85, 1.15]`), kg-weighted ratio in `[0.75, 1.20]` (no R32-style `0.19–0.43` overstatement), and `>= 75%` of judged sales within `[0.5x, 2.0x]`.

## §5b Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| Served `crop_production`, `plot_features`, `harvest_kg`, `yield_kg` | reuse | Baseline and sensitivity simulations run through the exact canonical transforms |
| Raw L1 `.dta` reads | reuse `get_dataframe` | Sanctioned IO only (`STANDING.md §4`) |
| Standalone audit + simulation module | new (`_burkina_harvest_container_audit.py`) | Unimported by any runtime builder so 0 cache hashes move |

## §6 Open questions for the human
- Tier-C ruling on `#1976`: choose among (a) leave `Sac gros` / `Sac moyen` / `Tine` unconverted in `2018-19` / `2021-22`, (b) apply validated container weights (nominal vs crop/state-conditioned — to be narrowed by the empirical results), or (c) defer until an EHCVM release unit-conversion table exists.

---
### Phase 3 — verification (fill at task end)

- `lsms_library/_burkina_harvest_container_audit.py` — OK (§§2, 4, 5, 5b): standalone diagnostic and non-mutating simulator; uses sanctioned `get_dataframe` / `get_categorical_mapping` and reuses `harvest_kg` / `yield_kg`; unimported by any runtime module or Burkina Faso builder.
- `lsms_library/countries/Burkina_Faso/_/CONTENTS.org` — OK (§§3, 5): records 2014 EMC `Y09C` audit, pre-stated bar, `2021-22` `s16d`/`s16c` tables (Panel, Cross_Section, Combined), harvest-state + single-unit-as-total explanation of `Tine` (`12.5` vs `20`) and `Sac gros` (`90` vs `100`), R32 valuation cross-check (`2018-19` & `2021-22`), and `harvest_kg`/`yield_kg` sensitivity table.
- `tests/test_gh1976_burkina_harvest_containers.py` — OK (§§4, 5): 7 offline tests (including AST import-closure & `_build_registry` closure checks) + 4 `@pytest.mark.requires_s3` held-data tests verified directly against node-local projected L1 sources; zero undeclared `pytest.skip`.
- Cache-hash & served-value invariance — OK (§4): `0 / 35` Burkina country cache hashes and `0 / 60` Burkina wave hashes moved vs base `7742cbcd4`; served `crop_production` (`56,580` rows), `2018-19` `harvest_kg` (`3,574` / `1,859,487.7` kg), and `2021-22` `harvest_kg` (`1,922` / `1,063,726.9` kg) unchanged; `find lsms_library/countries -name '*.parquet'` empty; `scripts/api_surface_audit.py --strict` exit 0.

# Prior-Art Ledger — #1598 Togo & Côte d'Ivoire `2021-22` NSU Food Weights Audit

> Per-task ledger. Inherits `STANDING.md` (§0). Pre-wiring empirical inventory,
> construction comparison, and `Quantity_kg` sensitivity audit for the two
> remaining countries open under GH `#1598` (`Togo` and `CotedIvoire`), with
> zero runtime edits and zero cache-hash movement.

**Search tier used:** ripgrep + git at `c0d350ba1` (`github/development` `6b97e0b5a`).

## §1 Task, restated

Complete the read-only pre-wiring and construction audit under GH `#1598` for
own-country `2021-22` EHCVM NSU food unit weights in `Togo`
(`2021-22/Data/ehcvm_nsu_tgo2021.dta`, evaluated against `2018` and `2021-22`
`food_acquired`) and `CotedIvoire` (`2021-22/Data/ehcvm_nsu_civ2021.dta`,
evaluated against `2018-19` and `2021-22` `food_acquired`), without mutating
`lsms_library/ehcvm.py`, any country builder/config, or any `CONTENTS.org` file
in git (`0` cache hashes moved).

Deliverables:
1. Standalone, unimported audit module `lsms_library/_ehcvm_togo_civ_nsu_audit.py`.
2. Offline synthetic + `@pytest.mark.requires_s3` held-data test suite
   `tests/test_gh1598_togo_civ_nsu_weights.py` pinning all empirical findings
   and proving zero build-closure / zero cache-hash coupling.
3. This prior-art ledger `.coder/ledger/1598-togo-civ-nsu-weights.md`.
4. Crisp Tier-C wiring recommendations for maintainer decision before extending
   `ehcvm.NSU_TABLES`.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `NSU_TABLES`, `nsu_unit_weights`, `derive_nsu_kg_factor` | `lsms_library/ehcvm.py:982-1215` | Shared EHCVM NSU national-median weight builder (`Benin`, `Burkina_Faso`, `Mali`, `Niger`, `Senegal`) | `tests/test_ehcvm_unit_weights.py` | reuse unchanged (read-only) |
| `nsu_product_crosswalk`, `nsu_codes_read_by_label`, `check_nsu_translation` | `lsms_library/ehcvm.py:1245-1450` | Older-wave product-label crosswalk & Benin unit/size label-carry + translation checks | `tests/test_ehcvm_unit_weights.py` | reuse unchanged (read-only) |
| `food_acquired_with_unit_weights`, `_nsu_factor`, `inputs_unit_weight` | `lsms_library/ehcvm.py:1602-1740` | Positional `s07b` join, `Quantity_kg` attachment, derivation stamping & provenance | `tests/test_ehcvm_unit_weights.py` | reference only (note positional guard vs Togo/CIV subset hooks) |
| `unit_weight_spread`, `ehcvm_unit_weight_spread` | `lsms_library/food_audit.py:1110-1201` | Multi-scale (`max/min >= 10`) & graded size-inversion screen (`GRADED_SIZE_CODES = (1, 2, 3)`) | `tests/test_ehcvm_unit_weights.py` | reference; extended to CIV `(2, 3, 4)` & `(1..5)` in audit module |
| `food_kg_factors` | `lsms_library/transformations.py` | `survey_kg` > `metric` > `item_unit` > `unit` > `none` ladder | `tests/test_ehcvm_unit_weights.py` | reuse unchanged |
| `Togo/2021-22/_/mapping.py:food_acquired` | `lsms_library/countries/Togo/2021-22/_/mapping.py:456-501` | Divides out regional `s07bq03a` factor & splits frame into 3–4 branch subsets before `_food_acquired_ehcvm` | `tests/test_togo_2021_wave.py` | replay read-only in simulation |
| `CotedIvoire/2021-22/_/mapping.py:food_acquired` | `lsms_library/countries/CotedIvoire/2021-22/_/mapping.py:768-794` | Withholds H rows, flags L rows, subsets frame into 3 branches before `_food_acquired_ehcvm` | `tests/test_civ_2021_wave.py` | replay read-only in simulation |
| `_ehcvm_togo_civ_nsu_audit.py` | `lsms_library/_ehcvm_togo_civ_nsu_audit.py` | Standalone unimported Part A (Togo) & Part B (CIV) inventory, 4-dim comparison & `Quantity_kg` simulator | `tests/test_gh1598_togo_civ_nsu_weights.py` | **new** (unimported -> 0 hashes move) |

## §3 Definitions & conventions in force

- `STANDING.md` §§3–4; `lsms_library/data_info.yml` (`food_acquired`); `.coder/ledger/1598-benin-nsu.md`.
- `Togo/_/CONTENTS.org`:
  - Lines `418-451`: `2018` `s07bq03b` lost Stata value labels; decoded via `ehcvm_units` + `UNIT_CODES_DECODED_FROM_2021 = {'659': 'Main', '660': 'Quartier', '662': 'Tête'}` (GH `#1557`). **Contradiction discovered**: line `444` states *"Code 114 (one row, tomato) has no label in either wave and stays a code"*, whereas `2021-22/Data/s07b_me_tgo2021.dta` (`s07bq03b`) and `ehcvm_nsu_tgo2021.dta` (`uniteID`) BOTH label code `114` as `'Caisse'` (0 consumed/weighed rows in `2021-22`).
  - Line `823`: `2018` `s07bq03c` code `98` (`208` rows) has no label in `2018`; `ehcvm_nsu_tgo2021.dta` labels `tailleID == 98` as `'Autre taille 1'` (0 weighed rows).
  - Lines `1051-1080`: `2021-22` `s07bq03b`/`s07bq07b` differ on codes `139`/`141`; `2018` `Fromage local` (`code 49`, 25 FCFA/Unité Petit) corresponds in price to `2021-22` `Fromage à base de soja` (`code 119`, 25 FCFA), NOT `Fromage` (`code 57`, 500 FCFA).
  - Lines `1086-1135`, `1599-1748`: `2021-22` `s07bq03a` regional factor divided out; Grand Lomé `unité` counts and `0`-recovered counts withheld (`3,906` NA purchased rows).
  - Lines `2224-2232`: `2026-12-20` entry noting `ehcvm_nsu_tgo2021.dta` has `29,685` market weighings across `1,246` keys, `poids_moyen` matches the mean, 1-stage vs 2-stage median agrees within 1% on `698` keys, and a future implementation must preserve row identity through the `2021-22` quantity edits and subset reads.
- `CotedIvoire/_/CONTENTS.org`:
  - Lines `1470-1474`: `2021-22` `s07bq03b` labels carry code prefixes (`139. Sachet`) and unit codes moved (`302`, `304`, ...); `s07bq03c` shifted (`2` was `Moyen` in `2018-19` and is `Petit` in `2021-22`).
  - Lines `1627-1706`, `2001-2105`: `2021-22` `s07bq03a` H rows withheld (`20,536` served rows, Quantity NA) and L rows flagged (`25,852`).
  - Lines `1900-1903`, `2739-2746`: `ehcvm_nsu_civ2021.dta` holds `53,078` market weighings (`poids`, `ipoids`, `unite_corr` `261`, `taille_corr` `632`, `id_2018`), not a pre-aggregated key -> weight table; left open under `#1598` until weight column, corrections, averaging, and cross-wave linkage are settled.

## §4 Invariants & assumptions

- Per `STANDING.md` §4: sanctioned IO (`get_dataframe`, `get_categorical_mapping`, `df_data_grabber`, `countries_root()`) only; no DVC CLI; no edits to `ehcvm.py`, `Togo/`, `CotedIvoire/`, `tests/fixtures/`, `dvc.lock`, `pyproject.toml`, `poetry.lock`, or `.github/pr_data_shards.json`.
- **Zero-hash-coupling invariant**: `_ehcvm_togo_civ_nsu_audit.py` is unimported by any runtime module or `_BUILD_TRANSFORMS` closure; `0` `Country._table_cache_hash` and `0` `Wave._input_hash` values move.
- **No `ehcvm.food_acquired_with_unit_weights` drop-in for `2021-22`**: Both `Togo/2021-22/_/mapping.py` and `CotedIvoire/2021-22/_/mapping.py` edit `Quantity` and/or split `df` into branch subsets before calling `_food_acquired_ehcvm`. `_nsu_factor` checks row-for-row equality of `df['Quantity']` against raw `s07bq03a`, so any future Tier-C wiring MUST compute `kg_factor` on the unmodified full wide frame BEFORE branching/editing, and preserve `Quantity_kg = NaN` on withheld/duplicated rows.
- **No `unit_codes='code'` for `CotedIvoire 2018-19`**: All six non-zero `2018-19` size codes shifted in `2021-22` (`{1:2, 2:3, 3:4, 4:7, 5:8, 6:9}`, affecting `86.5%` of `2018-19` consumed rows); `ehcvm.py` currently has no `sizes` translation dict in `NSU_TABLES[c]['translate']`.
- **Togo `2018` source path**: lives under `2018/Data1/s07b_me_tgo2018.dta` (`../Data1/` relative to `2018/Data/`).

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| `ehcvm.nsu_product_crosswalk`, `derive_nsu_kg_factor`, `_stated_kg`, `served_unit_labels` | reuse | Exact parity with wired EHCVM countries (`Benin`, `Burkina_Faso`, `Mali`, `Niger`, `Senegal`) |
| `transformations.food_kg_factors` | reuse | Exact `survey_kg` vs price-ratio ladder comparison |
| `Togo` & `CotedIvoire` wave hooks | replay read-only | Preserves exact `2021-22` regional-factor / H-withholding semantics without mutating builders |
| `_ehcvm_togo_civ_nsu_audit.py` | new | Standalone, unimported audit & sensitivity module (0 hashes move) |

## §6 Open questions for the human (Tier-C wiring rulings needed)

1. **Togo (`ehcvm_nsu_tgo2021.dta`, `29,685` weighings / `1,246` keys)**:
   - **Estimator choice**: `med2_reg_mil` (2-stage median over `11` `(region, milieu)` strata — matching sibling `ehcvm_nsu_*` stratum-table semantics) vs `med2_s00q06` (`12` strata splitting Lomé into `61` Arrondissements I–V & `62` Agoè-Nyivé/Golfe) vs `med1_raw` (1-stage pooled median) vs published `poids_moyen` (arithmetic mean, `26.5%` half-integer, `+1.7%` higher total kg due to right-skew in `49` multi-scale cells). Recommendation: **`med2_reg_mil`** (or `med1_raw`, within `0.2%` of total kg; reject `poids_moyen` mean).
   - **Togo `2018` `Fromage local` (`code 49`) stem-tier mismatch**: `nsu_product_crosswalk` maps `49 Fromage local` (25 FCFA soy cheese) via `stem` onto `57 Fromage` (500 FCFA dairy cheese: `3.41x–5.81x` heavier than `119 Fromage à base de soja` on `Sachet/Tas` and `0.79x` on `Unité Petit`). Decide whether to withhold `49` from `stem` or map `49 -> 119`.
   - **Togo `2018` `Gingembre` (`code 120`, `2,690` rows)**: unmatched because `2021-22` splits `142 Gingembre frais` vs `143 Gingembre moulu` (and `73 Choux` vs `89 Choux` — wait, `89` is absent from NSU weighings). Leave on ladder unless folded.
2. **Côte d'Ivoire (`ehcvm_nsu_civ2021.dta`, `53,078` weighings)**:
   - **Dim 1 (Weight column)**: **`poids`** is unambiguously superior to `ipoids` (`poids` is cleaned/final: `0` `>=10x` multi-scale cells vs `175` in `ipoids`; `77.4%` closer to peer medians on the `1,496` differing rows; `4` vs `411` >3x errors; `ipoids` is null on all `6,253` complement rows).
   - **Dim 2 (Key columns)**: raw `(uniteID, tailleID)` vs corrected `(unite_corr, taille_corr)`. Nearly indistinguishable on served `Quantity_kg` (`+0.02%` in `2021-22`, `+0.006%` in `2018-19`), but `raw` matches `1,767/1,769` `s07b_me_civ2021` keys vs `1,766/1,769` for `corr` (which drops `(114, 149, 8)` while gaining `973` `2018-19` rows via `5` new keys). Recommend **`raw`** for `2021-22` fidelity (or **`corr`** if preferring ANStat's `316` row corrections).
   - **Dim 3 (Aggregation order)**: **`2-stage`** (`(s00q01, s00q04)` `66` strata -> national median) vs `1-stage` pooled median (`-0.18%` kg in `2021-22`, `-0.10%` in `2018-19`). Recommend **`2-stage`** for cross-EHCVM parity with sibling stratum tables.
   - **Dim 4 (`2018-19` linkage)**: reject `id_2018` (`9.25%` coverage, `124/276` product divergences including `101` same-code-wrong-product joins, `140/276` size divergences); use **normalized label join with explicit `2018->2021` size translation `{0:0, 1:2, 2:3, 3:4, 4:7, 5:8, 6:9}`** + `39` carried units (including `120 Cuillère`) + optionally `4` moved units (`{303:316, 306:307, 318:330, 320:310}`) — requiring a `sizes` translation extension in `ehcvm.NSU_TABLES`.
   - **`nsu_complement_2018` (`5,666` rows)**: drives `27 / 32` PMG size inversions and contains `101` same-code-wrong-product donor copies; excluding it costs only `1.16` pp `2021-22` coverage (`82.46% -> 81.30%`). Decide whether to keep all `53,078` rows or exclude `nsu_complement_2018`.

---
### Phase 3 — verification

- `lsms_library/_ehcvm_togo_civ_nsu_audit.py` — OK (§§2, 4, 5): standalone unimported read-only audit & sensitivity module; uses sanctioned IO (`get_dataframe`, `get_categorical_mapping`, `df_data_grabber`) and reuses `ehcvm` + `food_kg_factors`; `100.00%` exact row alignment (`219,735 / 219,735` Togo, `581,855 / 581,855` CIV).
- `tests/test_gh1598_togo_civ_nsu_weights.py` — OK (§§4, 5): offline unit tests (swap detector, 2-stage vs 1-stage, `corr` vs `raw`, `id_2018` vs label join, AST + `_BUILD_TRANSFORMS` + 64-hex deterministic zero-hash-coupling proof) + `@pytest.mark.requires_s3` held-data tests pinning every Togo and CotedIvoire empirical finding with zero real household IDs and zero undeclared skips.
- Cache-hash & runtime invariance — OK (§4): `0` edits to `ehcvm.py` or country builders; `0` cache hashes moved; `find lsms_library/countries -name '*.parquet'` empty; `scripts/api_surface_audit.py --strict` exit 0.

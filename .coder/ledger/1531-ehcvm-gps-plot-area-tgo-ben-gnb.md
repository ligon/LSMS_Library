# Prior-Art Ledger — GH #1531 Pre-Ruling GPS Plot-Area Scale, Export-Field (`s16aq47` vs `s16aq47a`), and `farm_size`/`yield_kg` Policy Audit in Togo, Benin, and Guinea-Bissau

> Per-task ledger inheriting the repo §0 baseline in [STANDING.md](STANDING.md),
> `CLAUDE.md`, `lsms_library/data_info.yml`, and the prior documentary/header
> ledgers [1531-remote-task.md](1531-remote-task.md) and
> [1531-benin-togo-own-instruments-20261110.md](1531-benin-togo-own-instruments-20261110.md).

**Search tier used:** ripgrep + git + direct source inspection (`gitnexus` not invoked).
**Pinned commit:** `a7a1d18e50acb7244a581c735870822e5d8ee580`.

---

## §1 Task, restated

Conduct a read-only, zero-hash-movement pre-ruling audit across all six EHCVM
waves of `Guinea-Bissau` (`2018-19`, `2021-22`), `Benin` (`2018-19`, `2021-22`),
and `Togo` (`2018`, `2021-22`) — the three countries held off
`transformations.yield_kg(on='parcel')`'s literal land-key route by
`_YIELD_LAND_ROUTE_HELD` (GH #1460 / #1531). Specifically:

1. Quantify the empirical relationship between `s16aq47` (unitless GPS area)
   and `s16aq47a` (explicitly labelled `em m2`) on all `1,191` dual-present rows
   of `Guinea-Bissau 2018-19` `s16a_me_gnb2018.dta`, compare `s16aq47` on the
   `3,612` `q47`-only rows (`vague 1` vs `vague 2`) against farmer-declared plot
   area (`s16aq09a` / `s16aq09b`), and inspect `Guinea-Bissau 2021-22`
   `s16a_me_gnb2021.dta` (`plot_features` currently unwired).
2. Audit GPS area columns, magnitude quantiles (`> 100`, `> 500`, `> 1,000`),
   and `log10(GPS / farmer_ha)` bimodal (`0` vs `+4`) clusters by `vague`,
   region, farmer unit, and cluster across all six waves, plus how current
   `Country(c).plot_features()` populates `Area` and `MeasuredArea`.
3. Simulate Baseline vs Policy 1 (stated `q47a / 10000` in GNB + ratio-corroborated
   `m² -> ha` `/ 10000` + withholding unverified `> 500 ha` with farmer fallback)
   vs Policy 2 (GH `#327`-style conservative withholding of `m²`-contaminated
   `MeasuredArea` without guessing `1/10000`, with farmer fallback) on
   `plot_features`, `transformations.farm_size()`, Site Q
   `quantity_audit.implausible_quantities()`, and `#1460`
   `transformations.yield_kg(on='plot')`.
4. Deliver the unimported read-only diagnostic module
   `lsms_library/_ehcvm_gps_area_nonisa_audit.py` and offline + held-data
   regression tests `tests/test_gh1531_ehcvm_gps_plot_area_tgo_ben_gnb.py`
   with zero build-closure coupling and zero cache-hash movement.

---

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `plot_features_for_wave` (GNB / BEN / TGO) | `lsms_library/countries/Guinea-Bissau/_/guinea_bissau.py:56`, `Benin/_/benin.py:52`, `Togo/_/togo.py:173` | Current EHCVM builder: prefers `s16aq47` where `s16aq45 == 1`, else farmer `s16aq09a`/`s16aq09b`, then clamps `Area` to `(0, 1000]` ha (no `MeasuredArea` column, no fallback after clamp) | country tests | cite & mirror in baseline parity check; do NOT modify |
| `plot_features_for_wave` (sibling reference) | `lsms_library/countries/Burkina_Faso/_/burkina_faso.py:296`, `Mali/_/mali.py:220`, `Niger/_/niger.py:269` | Same EHCVM `(0, 1000]` GH `#327` clamp; Niger adds `MeasuredArea` + `GPSMeasured` under `#2187` | country tests | cite as precedent for `MeasuredArea` semantics |
| `_YIELD_LAND_ROUTE_HELD` / `yield_kg` | `lsms_library/transformations.py:8330`, `8466` | Holds `{'Benin', 'Guinea-Bissau', 'Togo'}` off `_YIELD_LITERAL_LAND_COUNTRIES` (`on='parcel'` joins nothing); `on='plot'` joins literal `field_parcel` key | `tests/test_transformations*` | reuse (`on='parcel'` documents hold; `on='plot'` simulates lifting `#1460` hold) |
| `farm_size` | `lsms_library/transformations.py:10415` | Household total `Area` per `(t, i)` (drops nonpositive/NA) | `tests/test_transformations*` | reuse |
| `implausible_quantities` (Site Q) | `lsms_library/quantity_audit.py:1403` | Screens `plot_features.Area` per `(country, t)` cell against `100× p90` (high) and `p10 / 100` (low) | `tests/test_gh1744*`, `test_gh1825*` | reuse |
| `get_dataframe`, `format_id`, `countries_root` | `lsms_library/local_tools.py:2506`, `lsms_library/paths.py` | Sanctioned IO and path resolution (STANDING §2/§4) | core tests | reuse |
| `_malawi_plot_area_unit_audit.py` | `lsms_library/_malawi_plot_area_unit_audit.py:1` | Precedent for unimported read-only pre-ruling plot-area audit module + zero-hash tests | `tests/test_gh1977_malawi_plot_area_units.py` | follow pattern (new module for EHCVM #1531) |

---

## §3 Definitions & conventions in force

- **Canonical `plot_features` schema** (`lsms_library/data_info.yml:1072-1091`): `Area` is required float in hectares; `AreaUnit` records the original survey unit; `MeasuredArea` is optional float in hectares from GPS alone with no fallback to farmer estimate (GH `#2101`, `#2187`). None of `Guinea-Bissau`, `Benin`, or `Togo` currently emits `MeasuredArea` on served `plot_features`.
- **EHCVM plot and household keys** (`Guinea-Bissau/_/CONTENTS.org:514-539`, `Benin/_/CONTENTS.org:648-671`, `Togo/_/CONTENTS.org:716-740`): `plot_id = "{s16aq02}_{s16aq03}"` (unique within household); `v = grappe` (one `vague` per `grappe`); `Togo 2018` agriculture source lives in `2018/Data1/s16a_me_tgo2018.dta` (not `Data/`).
- **Benin panel IDs** (`Benin/_/CONTENTS.org:1589-1606`, GH `#1705`): `Benin` `2021-22` wave scripts emit `E2_`-prefixed IDs, walked to `2018-19` IDs via `Country('Benin').updated_ids` (`6,815` linked households). `Guinea-Bissau` and `Togo` are not panel-linked (`updated_ids is None`).
- **Prior `#1531` instrument & header record** (`Guinea-Bissau/_/CONTENTS.org:920-972`, `Benin/_/CONTENTS.org:1063-1066`, `1162-1215`, `Togo/_/CONTENTS.org:1336-1392`):
  - All three countries' `2018` questionnaires ask `16A.47` in **hectares** (`S16a_Agri!EO5/EO6`), while the released `s16aq47` Stata variable labels state **no unit**.
  - Only `Guinea-Bissau 2018-19` ships a distinct `s16aq47a` ("em m2", present on `1,191` rows, all `vague 2` / `s16aq45 == 1`, alongside `3,612` `q47`-only and `5,070` neither). `Benin 2018-19`, `Benin 2021-22`, `Togo 2018`, `Togo 2021-22`, and `Guinea-Bissau 2021-22` have **no `s16aq47a`**.
  - Farmer area `s16aq09b` (`1 = Hectare`, `2 = m²`) and GPS flag `s16aq45` (`1 = Oui/Sim`, `2 = Non/Não`) are separate questions and do not assign a unit to `s16aq47`.
- **`#1460` yield land-route hold** (`lsms_library/transformations.py:8330`): `Benin`, `Guinea-Bissau`, and `Togo` are in `_YIELD_LAND_ROUTE_HELD`, so `yield_kg(cp, pf, on='parcel')` returns 0 rows with a `PlotGrainMismatchWarning`, while `on='plot'` joins the literal `field_parcel` key.

---

## §4 Invariants & assumptions

- All `STANDING.md §4` invariants apply: sanctioned IO only (`Country`, `get_dataframe`, `countries_root`), zero `pyreadstat`/`pd.read_stata`, zero DVC CLI calls, zero network/S3 calls, zero in-tree `.parquet` outputs.
- **Zero hash movement**: `lsms_library/_ehcvm_gps_area_nonisa_audit.py` is unimported by every runtime module, country module, and wave script, and no existing tracked `lsms_library/` or `CONTENTS.org` file is modified (`0` `Country._table_cache_hash`, `0` `Wave._input_hash`, `0` `_BUILD_TRANSFORMS` closure changes).
- **Exact baseline parity & nullable-unit quirk**: Current `plot_features_for_wave` runs `est_raw.where(est_unit != 2, est_raw / 10000)` on nullable `Int64`, which evaluates `pd.NA != 2` as `<NA>` (falsy) and divides 1 `Guinea-Bissau 2018-19` row (`s16aq09a=15, s16aq09b=NA`) by `10,000` (`0.0015 ha`). Baseline simulation reproduces this exact builder semantics (`max_abs_diff == 0.0`, exact NA match across all wired waves), while candidate policies require explicit unit code `in {1, 2}`.
- **Togo 2018 4-row all-NA drop**: `s16a_me_tgo2018.dta` has `9,557` valid plot rows; `Country('Togo').plot_features()` serves `9,553` `2018` rows because `4` rows are already all-NA across all 8 raw `s16a` payload columns at source and are dropped by `Country._finalize_result`'s `dropna(how='all')`.
- **Site Q self-masking**: In `Guinea-Bissau 2018-19` (`p90 = 497.2 ha`) and `Benin 2018-19` (`p90 = 113.1 ha`), `m²`-contaminated plots in `(100, 1000]` inflate `p90` above `100 ha` so `100 × p90 > 1,000 ha` exceeds the `#327` clamp and Site Q flags **0** high-tail rows!
- **Privacy**: No real household IDs, cluster IDs, or enumerator IDs in any tracked file, return structure, or test assertion.

---

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| Raw `s16a` / `s00` reading | reuse `get_dataframe` + `countries_root` | STANDING §2/§4 sanctioned IO |
| Baseline served tables | reuse `Country(c).plot_features()`, `crop_production()`, `cluster_features()`, `updated_ids` | Cached L2 fast path; guarantees exact parity |
| Household farm size | reuse `transformations.farm_size` | §0/§2 canonical transform |
| `#1460` yield counterfactual | reuse `transformations.yield_kg(..., on='plot')` | Exact literal land-key route held by `_YIELD_LAND_ROUTE_HELD` |
| Site Q high/low screen | reuse `quantity_audit.implausible_quantities` | Exact served Site Q definition |
| Pre-ruling audit module | new `lsms_library/_ehcvm_gps_area_nonisa_audit.py` | Unimported diagnostic module scoped to GH `#1531` (mirrors `_malawi_plot_area_unit_audit.py`) |

---

## §6 Open questions for the human (ruling required before any builder edit)

1. **Guinea-Bissau (`2018-19` & `2021-22`) — `s16aq47` is overwhelmingly non-hectare AND carries a latitude-locked coordinate artifact in `[20k, 30k]` and `[50k, 70k]`**:
   - In `2018-19`, `93.7%` of positive `s16aq47` (`3,775 / 4,027`) are `> 100`, only `85` (`2.1%`) are `<= 10 ha`, and on the `1,191` dual `q47`/`q47a` rows: `653` have `q47 == 0` while `q47a > 0`, `0` satisfy `q47 == q47a / 10000`, `33` satisfy `q47 == q47a`, and `463` have `q47` in `[10k, 35k]` or `[50k, 70k]` while `q47a` median is `~400`.
   - Across all `2018-19` plots, `662` rows sit in `[20k, 30k]` (`within-grappe CV = 1.3%`, `corr_latitude = +0.71`) and `302` sit in `[50k, 70k]` (`within-grappe CV = 1.1%`, `corr_latitude = +0.79`), versus control `(100, 1000]` (`CV = 48.4%`, `corr_latitude = +0.002`). The identical `[20k, 30k]` (`118`) and `[50k, 70k]` (`188`) clusters recur in unwired `2021-22`, where `96.2%` of positive `s16aq47` (`5,990 / 6,224`) are `> 100`.
   - **Critical ruling consequence**: Naive ratio-corroborated `/ 10,000` (Policy 1) converts `435` of those latitude-locked artifact rows (`387` in `[20k, 30k]`, `48` in `[50k, 70k]`) into spurious `2.5–6 ha` plots and leaves `419` uncorroborated `(100, 500]` rows unwithheld (`218` Site Q flags). Even stated `s16aq47a / 10000` yields median `0.040 ha` (`4,806 kg/ha` median yield). Should Guinea-Bissau withhold unitless `s16aq47` (Policy 2, falling back to farmer `est_ha`), or adopt `s16aq47a / 10000` only on the `1,187` explicitly-labelled rows while withholding `s16aq47`?
2. **Benin (`2018-19` & `2021-22`) — clean `10,000×` `m²` mode PLUS intermediate `(100, 500]` sub-1000 contamination (notably `Mono` 2018-19 at `log10 ~ 2.2–2.9`)**:
   - Policy 1 leaves `Mono` and other `(100, 500]` rows outside `[3, 5]` untouched (`mean Area = 13.07 / 6.54 ha`, `207 / 101` yields `< 10 kg/ha`). Policy 2 (withholding `> 100 ha` or `log10 >= 2.5` without `/ 10,000` guessing, with farmer fallback in `Area`) brings mean `Area` to `2.54 / 1.84 ha`, `farm_size` mean to `5.09 / 3.76 ha`, Site Q high flags to `0 / 2`, and yields `< 10 kg/ha` down `364 -> 45` and `184 -> 32`.
   - Ruling needed: conservative withholding (Policy 2, matching GH `#327` / Niger `#2187` discipline of never guessing unlabelled unit conversions) vs ratio-corroborated `/ 10,000` on the clean `> 1,000` `m²` tail plus withholding `(100, 1000]`?
3. **Togo (`2018` vs `2021-22`) — `2021-22` is ALREADY clean; `2018` is a sharp bimodal `ha`/`m²` split**:
   - `Togo 2021-22` has `0` GPS values `> 100 ha` (max `51.65 ha` on `s16aq45 == 1`), `0` Site Q high flags, and identical distributions under Baseline, Policy 1, and Policy 2.
   - `Togo 2018` has `1,749` plots in `log10 in [3, 5]` (`1,528` `> 1,000 ha` currently clamped without fallback + `275` in `(100, 1000]` triggering `244` Site Q high flags). Under Policy 2, mean `Area` drops `18.23 -> 0.89 ha`, Site Q high flags drop `244 -> 4`, and `< 10 kg/ha` yields drop `31 -> 0`.
   - Ruling needed: lift `_YIELD_LAND_ROUTE_HELD` for `Togo` (or wave-scoped `Togo 2021-22` immediately, and all three countries once the `#1531` area policy lands) AND standardize `MeasuredArea` + farmer fallback after GPS clamping across all three countries?

---

### Phase 3 — verification

- `lsms_library/_ehcvm_gps_area_nonisa_audit.py` — **OK (anchored on §§2–5)**: read-only, unimported by all runtime modules (`0` AST imports, `0` `_BUILD_TRANSFORMS` closure coupling, `0` cache hashes moved); reuses `get_dataframe`, `countries_root`, `Country`, `transformations.farm_size`, `transformations.yield_kg`, `quantity_audit.implausible_quantities`; bit-for-bit `0.0` baseline `Area` parity across all five wired waves.
- `tests/test_gh1531_ehcvm_gps_plot_area_tgo_ben_gnb.py` — **OK (anchored on §§3–5)**: covers synthetic offline unit tests (q47 vs q47a reconciliation, `log10` mode detection, geographic-band CV/lat check, Policy 1/2 counterfactual accounting, AST / `_BUILD_TRANSFORMS` / 64-hex hash-stability proof) and `@pytest.mark.requires_s3` held-data assertions across all three countries / six waves with zero real IDs.

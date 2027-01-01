# Prior-Art Ledger — GH #1699 (`GhanaLSS` `community_prices` -> `food_quantities` Feasibility & Design Audit)

> Per-task ledger inheriting the §0 baseline in [STANDING.md](STANDING.md),
> `CLAUDE.md`, and `lsms_library/data_info.yml`.

**Search tier used:** ripgrep + git (floor). Line anchors verified against the
current checkout (`a7a1d18e5`).

## §1 Task, restated
Pre-ruling feasibility and design audit for GH `#1699` (former `#562` phase 3b)
on `GhanaLSS`: evaluate whether, for `food_acquired` rows recording `Expenditure`
without physical `Quantity` (`u == 'Value'` across GLSS1–7), the derived
`food_quantities` path should optionally or by default impute
`Quantity = Expenditure / price` from an inverted hierarchical median-price
ladder over `Country('GhanaLSS').community_prices()`, while keeping
`food_acquired` and `food_prices` untouched (`#1132` / `#781`). Delivered as an
unimported read-only diagnostic and prototype module
(`lsms_library/_ghanalss_community_price_imputation_audit.py`) plus synthetic
and held-data tests (`tests/test_gh1699_ghanalss_community_price_quantity.py`),
with no change to framework or country files.

It answers part of the issue. The issue asks for a native-unit path with kilograms worked
out afterwards; here native units are used only for items priced in a single unit, and the
main scenario is metric. Litres are counted as kilograms unless `volume_as_mass=False`, an
assumption.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `KNOWN_METRIC` / `_FLUID_UNITS` | `lsms_library/transformations.py:1738` / `1768` | Canonical metric mass/volume -> kg map and `volume_as_mass` fluid subset | `tests/test_volume_as_mass_kwarg.py` | reuse |
| `_CURRENCY_DENOMINATED_UNITS` | `lsms_library/transformations.py:1094` | Excludes `u='Value'` from constant price-ratio kg inference (GH `#770`) | `tests/test_currency_denominated_units.py` | reuse (anchor) |
| `food_kg_factors` | `lsms_library/transformations.py:2827` | Per-row kg-per-unit ladder with `no_kg` enforcement | `tests/test_food_kg_factors*.py` | reuse |
| `food_quantities_from_acquired` | `lsms_library/transformations.py:5407` | Derived `food_quantities(units='kgs'|'units')` with `u='Value'` carry rule | `tests/test_currency_denominated_units.py` | reuse (anchor) |
| `food_prices_from_acquired` | `lsms_library/transformations.py:5560` | Derived `food_prices(units='kgvalue'|...)`; drops `u='Value'` rows | `tests/test_currency_denominated_units.py`, `tests/test_coverage_matrix.py` | reuse (anchor) |
| `median_price_valuation` | `lsms_library/transformations.py:12136` | WB geography-ladder median unit price (`threshold=10`, `Quantity * price`) | `tests/test_median_price_valuation.py` | contrast / invert (audit prototype) |
| `lsms_library/derivations.py` | `lsms_library/derivations.py:1` | `Derivation` column (`country::table::name`, `+`-joined) and `derivations.yml` contract | `tests/test_derivations.py` | reuse contract |
| `GhanaLSS/_/glss_prices.py` | `lsms_library/countries/GhanaLSS/_/glss_prices.py:1` | Shared `community_prices` builder `(t, v, j, u, obs)` + `Price`, `NumberOfUnits`, `Description` | `tests/test_ghanalss_community_prices.py` | read-only consumer |
| `GhanaLSS/_/community_prices.py` | `lsms_library/countries/GhanaLSS/_/community_prices.py:1` | Country concatenator for the 6 waves shipping price files (`2005-06` absent) | `tests/test_ghanalss_price_concatenator_refusal.py` | read-only consumer |
| `_community_prices._compare` | `lsms_library/_community_prices.py:139` | Precedent: one cluster/market vote via per-cluster median before higher-rung median | `tests/test_suspect_community_prices.py` | precedent for `cluster_median_first` |
| `GhanaLSS/_/no_kg_factor.yml` | `lsms_library/countries/GhanaLSS/_/no_kg_factor.yml:1` | Declares `Egg` count units (`Single`, `Piece`, ...) as no inferred kg (GH `#1042`) | `tests/test_ghanalss_egg_no_kg.py` | reuse via `Country._no_kg_factor_cells()` |

## §3 Definitions & conventions in force
- **Derived food tables** (`food_expenditures`, `food_prices`, `food_quantities`):
  per `STANDING.md §3` and `lsms_library/transformations.py:5407-5570`; `food_quantities(units='kgs')`
  carries `u='Value'` rows through in native `u='Value'` (GH `#770`, `GhanaLSS/_/CONTENTS.org:2798-2825`).
- **`#1132` / `#781` `food_prices` verdicts**: `.coder/coverage/absent_verdicts.csv:33-35`
  and `GhanaLSS/_/CONTENTS.org:2659-2730`. GLSS1 (`1987-88`) and GLSS2 (`1988-89`)
  `food_prices` are closed `correctly-empty` because imputing `Quantity = Expenditure / community_price`
  into `food_acquired` would make household `food_prices` re-serve `community_prices` under another name.
  GLSS3 (`1991-92`) is `empty-pending-machinery` (8H farmgate `All`-unit decision).
- **`community_prices` grain and column contract**: `GhanaLSS/_/data_scheme.yml:196-269`,
  `GhanaLSS/_/glss_prices.py:1-85`, and `GhanaLSS/_/CONTENTS.org:5009-5345`. Index is
  `(t, v, j, u, obs)` with reported `Price`, `NumberOfUnits`, `Description`.
  - GLSS1/2 (`1987-88`, `1988-89`): `PRICE.DAT`, `QUANn * lot` in `NumberOfUnits`, `PRICEn` in `Price`; 165 / 112 clusters (`163/176`, `106/170` in `sample().v`).
  - GLSS3/4 (`1991-92`, `1998-99`): `G3PRICE.DTA` / `G4PRICE.DTA` ship per-basis `p` in `Price` and form `Basis` in `NumberOfUnits` (0.17 kg evaporated milk, 720 ml gin, 20 sticks cigarettes, 1.0 elsewhere); `256/365` and `251/300` sample clusters priced.
  - GLSS5 (`2005-06`): `asked-not-distributed` (`.coder/coverage/absent_verdicts.csv:13`, `CONTENTS.org:5331-5344`).
  - GLSS6 (`2012-13`): `price_sec{0,1,2}.dta`, weighed `s1stkg`/`s1stpx` for foods (`Kg`/`Liter`), `Other Unit` (`NumberOfUnits=NA`) for non-foods (`Tobacco`); `1,015/1,200` sample clusters priced (collected at 323 region/district/market keys).
  - GLSS7 (`2016-17`): `g7price.dta`, per-observation `price{a,b,c}`/`quantity{a,b,c}`/`unit{a,b,c}`; `398/1,000` sample clusters priced; **GH `#826` caveat (`CONTENTS.org:5124-5172`)**: container `NumberOfUnits` frequently records content weight in grams (e.g. `Millet`/`Bowl` `Price=4`, `NumberOfUnits=4000`), metric-prefix miscoding affects both instruments, and two documented `2016-17` clusters carry a mis-keyed sibling EA's rows.
- **Geography availability across waves**: `GhanaLSS/_/CONTENTS.org:444-475` and `1286-1298`.
  `sample().strata` is 100% NULL in `1987-88` and `1988-89` (`absent`), and equals `cluster_features().Region` (10 regions) on 100% of clusters in `1991-92`..`2016-17`. `cluster_features().Region` is 100% populated across all 7 waves (BID Appendix I in GLSS1/2).
- **`Derivation` key format**: `country::table::name` (`lsms_library/derivations.py:42-50`),
  `+`-joined sorted on rows with multiple keys (relevant in GLSS1/2 `s='produced'` rows already carrying `GhanaLSS::food_acquired::12b-fortnight`).

## §4 Invariants & assumptions
- All repo-wide invariants in `STANDING.md §4` (sanctioned IO only, pandas 3.0 hygiene, no `v` baked into household parquets, `countries_root()` path resolution).
- **Zero-impact / pre-ruling scope**: `_ghanalss_community_price_imputation_audit.py` MUST NOT be imported by any production module in `lsms_library/` and MUST NOT appear in `_build_registry._BUILD_TRANSFORMS` or any closure part (checked statically; no before/after hash comparison was made).
- **`#1132` non-contamination invariant**: `food_acquired` and `food_prices` MUST remain completely untouched; any future Phase 3b imputation belongs strictly on the derived `food_quantities` path.
- **Threshold incompatibility with `median_price_valuation`**: `median_price_valuation` defaults to `threshold=10` (`lsms_library/transformations.py:12144`), designed for household transactions. A GLSS price form has three vendor slots per item. A cluster and item can hold more rows than that, where several forms or several price items meet on one label (`CONTENTS.org`, "three vendors per item"), but few hold ten: `threshold=10` reduces cluster `v`-rung coverage from 25%–58% to 0.0%–0.7%.
- **One vote per cluster is not one vote per market in GLSS6.** Prices there were collected at 323 market keys for 1,015 EAs, and up to 20 EAs carry one market's prices.
- **GLSS7 GH `#826` screen is a scenario, not a ruling.** `CONTENTS.org` leaves "consumer screening and quantity-basis metadata" open. In this audit, without filtering `2016-17` observations to `u in KNOWN_METRIC or NumberOfUnits == 1`, `Price / NumberOfUnits` produces 4,000x quantity overestimates on container rows (holdout `p90` log error explodes `+1.20 -> +8.24` on produced rows and `+0.69 -> +1.63` on purchased rows).
- **No real household identifiers** in tracked files or tests; no hardcoded 64-char hex cache hashes; no `pytest.skip` / `pytest.importorskip`.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Metric unit -> kg factor (`KNOWN_METRIC`, `_FLUID_UNITS`) | reuse | Exact canonical table in `transformations.py:1738` |
| Household `Quantity_kg` benchmark (`food_kg_factors` + `no_kg`) | reuse | Canonical food kg ladder in `transformations.py:2827` |
| Baseline `food_prices` / `food_quantities` verification | reuse | `food_prices_from_acquired` / `food_quantities_from_acquired` (`transformations.py:5407, 5560`) |
| Inverted `community_prices` median ladder (`obs` reduction + `Expenditure / price`) | new (read-only audit prototype) | `median_price_valuation` computes `Quantity * price` from transaction columns on a single frame with `threshold=10`, not cross-table `Expenditure / price` over `(t, v, j, u, obs)` `community_prices`; prototyped read-only ahead of `#1699` ruling |
| 7-wave `u='Value'` x `community_prices` census & GLSS4–7 holdout evaluator | new (read-only audit) | Task-specific pre-ruling diagnostic for GH `#1699` |

## §6 Open questions for the human (GH `#1699` ruling decisions)
1. **Default vs opt-in API**: Should `food_quantities` impute `u='Value'` rows from `community_prices` **opt-in only** (e.g. `price_source='community_prices'` or `impute_value=True`, leaving default `food_quantities()` untouched so `u='Value'` carry-through stays pure reported quantities) or by default on GLSS1–4 & GLSS6?
2. **Unit scope (`metric_kg` vs `kg_else_single_native`) & GLSS7 exclusion**: Should imputation restrict to metric `community_prices` units (`u -> 'kg'` directly; zero unit ambiguity; at most 46%/42%/75%/74%/86% of `u='Value'` expenditure in GLSS1/2/3/4/6: the share on items with any metric price, a ceiling on what a rung reaches) or also emit single-unit native containers (`Beer Bottle`, `Fanta Bottle`, `Stick`, `Piece`)? And should `2016-17` be excluded (99.98% of its `u='Value'` rows are prepared meals eaten away from home, where `community_prices` is multi-unit `Plate`/`Service`/`Bowl`)?
3. **GLSS1/2 `s='produced'` rows (`12b-fortnight`)**: In GLSS1/2, `u='Value'` covers both `s='purchased'` (50.8k / 49.3k rows) and `s='produced'` (20.8k / 23.3k rows, whose `Expenditure` is already derived via `12b-fortnight` at market replacement cost). Should Phase 3b impute both sources or `s='purchased'` only?
4. **Geographic intermediate rung & `obs` reducer**: Confirm `cluster_median_first` (one vote per cluster, matching `_community_prices._compare`), `cluster_features().Region` (recovering the 10-region intermediate rung in GLSS1/2 where `sample().strata` is NULL), and cluster-rung minimum `min_v_obs=1` (vs `median_price_valuation`'s `threshold=10`, which kills the `v` rung).
5. **`Derivation` registration on derived `food_quantities`**: `derivations.yml` currently governs stored table derivations (`food_acquired`, `interview_date`, `crop_production`, `livestock`, `labor`). Confirm whether `GhanaLSS::food_quantities::community-price-imputed` should be stamped as a `Derivation` column on the derived `food_quantities` output (and `+`-joined with `12b-fortnight` if GLSS1/2 produced rows are included).

---
### Phase 3 — verification (filled after implementation & test run)
- `lsms_library/_ghanalss_community_price_imputation_audit.py::normalize_community_prices` — OK (anchored on §2/§3/§4): reuses `transformations.KNOWN_METRIC` / `_FLUID_UNITS` and enforces GH `#826` screen.
- `lsms_library/_ghanalss_community_price_imputation_audit.py::build_community_price_ladder` — OK (anchored on §2/§4/§5): implements both `cluster_median_first` (per `_community_prices._compare`) and `pooled_obs`, plus configurable rung thresholds and multi-unit classification.
- `lsms_library/_ghanalss_community_price_imputation_audit.py::impute_value_quantities` — OK (anchored on §3/§4): pure read-only prototype; preserves `food_acquired` and `food_prices` (`#1132` invariant) and uses `derivations.py` `+`-joined key contract.
- `lsms_library/_ghanalss_community_price_imputation_audit.py::census_ghanalss_value_vs_community_prices` — OK (anchored on §3/§5): complete 7-wave census across `Region`, `strata`, `threshold=10`, and `obs` reducers.
- `lsms_library/_ghanalss_community_price_imputation_audit.py::validate_holdout_quantified_waves` — OK (anchored on §2/§3/§5): reuses `transformations.food_kg_factors` and compares native `(j, u)` and metric per-kg quantities with reported ones on GLSS4–7. Descriptive: those rows have a reported unit and a different item mix, so the errors are not those of the rows to be imputed.
- `tests/test_gh1699_ghanalss_community_price_quantity.py` — OK (anchored on §4): invented frames, `requires_s3` counts, and static reachability checks.

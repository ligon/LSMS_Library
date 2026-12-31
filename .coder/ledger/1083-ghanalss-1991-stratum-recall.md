# Prior-Art Ledger — GH #1083 (`GhanaLSS` `1991-92` Stratum-Varying Food Recall Window)

> Per-task ledger inheriting the repo §0 baseline in `.coder/ledger/STANDING.md`.
> Pre-ruling diagnostic and design audit for GH `#1083` (zero production builder,
> framework, or cache-hash edits on this branch).

**Search tier used:** ripgrep + git (floor). Line anchors verified against `ae1792a2`.

## §1 Task, restated
Diagnose and simulate per-row recall-window stamping for `GhanaLSS` wave
`1991-92` (GLSS3) across its canonical `food_acquired` table and derived
`food_expenditures` / `food_quantities` tables so that `period=` conversion
(`lsms_library/recall.py:to_period`) can reconcile GLSS3's within-wave
variation (`within_wave_variation: stratum` in
`lsms_library/countries/GhanaLSS/_/recall.yml`). Because stamping per-row
exposure and propagating it across the `visit` collapse in `food_expenditures`
and `food_quantities` touches core framework contracts (`recall.py`,
`transformations.py`, `country.py`, `feature.py`, and `data_info.yml`) and
would move `GhanaLSS/1991-92` + framework cache hashes, this pre-ruling audit
delivers an unimported, read-only diagnostic and simulation module
(`lsms_library/_ghanalss_1991_stratum_recall_audit.py`) plus unit and held-data
verification tests (`tests/test_gh1083_ghanalss_1991_stratum_recall.py`) with
zero cache-hash movement.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `RecallRecord`, `recall_records`, `to_period`, `unavailable_reason`, `PERIOD_DAYS`, `PERIOD_TABLES`, `period_days`, `period_refusal` | `lsms_library/recall.py:216-990` | Loads per-country `_/recall.yml`, enforces `within_wave_variation` refusal (`PeriodUnavailableError`), rescales derived food flows by declared wave exposure | `tests/test_recall_period.py`, `tests/test_recall_record.py` | reuse (`period_days`, `PERIOD_TABLES`, `period_refusal`, `recall_records`, `to_period`) |
| `food_expenditures_from_acquired`, `food_quantities_from_acquired` | `lsms_library/transformations.py:5186,5407` | Runtime derivations from `food_acquired` collapsing `visit` (and `u` for expenditures) | `tests/test_recall_period.py`, schema/feature tests | reuse directly in simulation |
| `PeriodUnavailableError` | `lsms_library/errors.py:86` | Typed `ValueError` raised when any wave in `df` lacks an established single window | `tests/test_recall_period.py` | reuse (verify current refusal on `1991-92`) |
| `Country._FOOD_DERIVED` / `Country.__getattr__` `period=` hook | `lsms_library/country.py:12747-12770` | Applies `to_period` before `_relabel_j` / `market=` / `numeraire=` and offers `Feature` wave-grain continuation | `tests/test_recall_period.py` | document for maintainer ruling (untouched) |
| `Country._join_v_from_sample` | `lsms_library/country.py:5096` | Joins `v` from all-waves `sample()` (GH `#1897`); single-wave held runs read `Wave('1991-92')` directly | integration tests | observe invariant (do not trigger non-`1991-92` reads) |
| `GhanaLSS/1991-92/_/food_acquired.py` | `lsms_library/countries/GhanaLSS/1991-92/_/food_acquired.py:1-221` | Builds GLSS3 `food_acquired` `(t, i, j, u, s, visit)` from `S9B.DTA` (`s9bq1..s9bq10` -> visits `2..11`) and `S8H.DTA` (`s8hq3..s8hq12` -> visits `2..11`) | `tests/test_ghanalss_visit_alignment.py` | untouched (audit reads its cached output via `Wave`) |
| `GhanaLSS/_/recall.yml` | `lsms_library/countries/GhanaLSS/_/recall.yml:36-42` | Declares `1991-92` with `basis: questionnaire`, `within_wave_variation: stratum`, `recall_days: null`, `n_asks: null` | `tests/test_recall_period.py:1150-1158` | untouched (pre-ruling) |
| `get_dataframe`, `format_id` | `lsms_library/local_tools.py` | Sanctioned raw DTA reader and household/cluster ID formatter | core tests | reuse (per `STANDING.md §4`) |
| `_BUILD_TRANSFORMS`, `_closure_parts` | `lsms_library/_build_registry.py:70` | Tracks build-time transforms and closure parts hashed into `lsms_cache_hash` | `tests/test_build_transform_hash.py` | verify zero coupling |
| `_ghanalss_1991_stratum_recall_audit` | `lsms_library/_ghanalss_1991_stratum_recall_audit.py` | Read-only pre-ruling diagnostic & `period=` simulation for GLSS3 stratum-varying recall | `tests/test_gh1083_ghanalss_1991_stratum_recall.py` | new (unimported diagnostic module) |

## §3 Definitions & conventions in force
- **Sanctioned IO & paths**: per `STANDING.md §2/§4`, read source `.DTA` files only via `get_dataframe` and resolve config/data paths via `countries_root()`.
- **GLSS3 household key `i`**: `format_id(clust) + format_id(nh, zeropadding=2)` (`lsms_library/countries/GhanaLSS/1991-92/_/mapping.py:42-46`, GH `#256`).
- **GLSS3 visit-to-question alignment**: `S9B` `s9bq1..s9bq10` and `S8H` `s8hq3..s8hq12` correspond to interviewer visits `2..11` (`visit = k + 1` for `S9B`, `visit = k - 1` for `S8H`; `1991-92/_/food_acquired.py:86-93,144-149`). Visit 1 is intake.
- **GLSS3 nominal stratified recall design**: per `G3Intman.pdf §1.9` and `GhanaLSS/_/CONTENTS.org:1652-1689`, urban protocol is `11` visits at `3`-day intervals (`10` asks x `3` d = `30` days; diary-assisted; 15 hh/workload), rural protocol is `8` visits at `2`-day intervals (`7` asks x `2` d = `14` days; unaided; 10 hh/workload).
- **`period=` calendar constants & refusal contract**: `PERIOD_DAYS = {'day': 1.0, 'week': 7.0, 'month': 365.25/12, 'year': 365.25}` (`lsms_library/recall.py:669-674`), `PERIOD_TABLES = {'food_expenditures': ('Expenditure',), 'food_quantities': ('Quantity',)}` (`recall.py:681-684`), `food_prices` and `food_acquired` refuse `period=` with `TypeError` (`recall.py:699-717`).
- **Declared vs realized exposure**: per `lsms_library/recall.py:60-76` and `GhanaLSS/_/CONTENTS.org:1800-1815`, `period=` divides by declared protocol exposure, NEVER by realized elapsed interview days (which injects fieldwork tempo, elasticity 0.018 on GLSS4; Scott & Amenuvegbe 1990).
- **Per-row window columns elsewhere in schema**: `RecallWindow` (string, e.g. `food_consumed`, `food_away`, `nonfood_expenditures`; `lsms_library/data_info.yml:4387,4434,4756`) and `RecallDays` (`food_own_gift_7d`; `docs/guide/recall.md:54-56`).

## §4 Invariants & assumptions
- All `STANDING.md §4` invariants apply (sanctioned IO, pandas 3.0 compliance, no baked `v`, no hardcoded cache hashes).
- **Produced-row price padding in GLSS3 (`CONTENTS.org:1703-1713`)**: `food_acquired` replicates `s8hq14` farmgate `Price` across visits `2..11`, producing `207,293` price-only rows (`Quantity.isna()`) out of `287,712` produced rows (`80,419` with `Quantity.notna()`). Observation counts on produced rows MUST count `Quantity.notna()`, not row counts.
- **Cover-page vs `POV_GH` household universe (`CONTENTS.org:70-77, 6244-6252`)**: `S0A.DTA` and `S1.DTA` have `4,552` households across `366` clusters; `POV_GH.DTA` (the `sample` source) has `4,523` households across `365` clusters (`29` households absent from `POV_GH`: `19` in `POV_GH` clusters and `10` in one cluster absent from `POV_GH`). Empirically verified: `0` of those `29` households appear in `S9B.DTA`, `S8H.DTA`, or `food_acquired`, so `100%` of GLSS3 food households have a `POV_GH.DTA` / `sample` record.
- **Critical new finding — `11` urban-coded (`loc2 = 1`) clusters (`110` households) fielded and annualized on the rural 8-visit / 14-day schedule**: `POV_GH.loc2 == 1` ("Urban") has `1,578` households across `100` clusters, of which `89` clusters (`1,468` hh) follow the 11-visit / 30-day urban protocol while `11` clusters (`110` hh, all `loc3 = 2` "Other Urban", all 10-hh rural workload takes) have `0` visits `9..11` in `S0B.DTA`, `0` positive `S9B` `q8..q10` / `S8H` `q10..q12` entries, median `14.0`-day span (for the 9 clusters with `S0B` dates), and were annualized by GSS in `EXP10.DTA`, `EXP7.DTA`, and `POV_GH.DTA` with the **exact rural factors** (`365/12` and `0.91781230`). A naive `sample.Rural`-only lookup (`Urban -> 30 d`) understates these `110` households' weekly food flow by `-53.33%` (`14/30`).
- **Zero cache-hash movement**: this diagnostic module is unimported by production code and registers nothing in `_BUILD_TRANSFORMS`, leaving every `Country._table_cache_hash` and `Wave._input_hash` untouched.
- **No real household identifiers** in tracked files (`lsms_library/`, `tests/`, `.coder/ledger/`).

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Raw DTA reads & ID formatting | reuse (`get_dataframe`, `format_id`, `countries_root`) | `STANDING.md §4` sanctioned IO |
| Derived food tables (`food_expenditures`, `food_quantities`) | reuse (`transformations.food_expenditures_from_acquired`, `food_quantities_from_acquired`) | `STANDING.md §5` standing default |
| Period vocabulary, target days & refusal messages | reuse (`recall.period_days`, `recall.PERIOD_TABLES`, `recall.period_refusal`, `recall.to_period`) | single source of truth in `recall.py` |
| GLSS3 pre-ruling stratum recall diagnostic & row-stamped simulation | new (`lsms_library/_ghanalss_1991_stratum_recall_audit.py`) | `recall.to_period` currently supports wave-constant exposure only; this module provides pre-ruling empirical verification and simulation without moving hashes |

## §6 Open questions for the human
1. **Exposure-assignment rule for the `11` urban-coded (`loc2 = 1`) 8-visit clusters (`110` households)**: should GH `#1083` stamp `RecallDays` using **Rule B (GSS field-protocol cluster schedule: 89 11-visit clusters = 30 d, 276 8-visit clusters = 14 d)** — matching `S0B.DTA`, `S9B`/`S8H`, and GSS's own `EXP10`/`EXP7`/`POV_GH` annualization with 100% concordance — or **Rule A (`sample.Rural` / `POV_GH.loc2`: Urban = 30 d, Rural = 14 d)**, which systematically divides 110 14-day households by 30 days (`-53.33%`)? (Recommendation: **Rule B**, stamped at build time on `food_acquired` with an explicit derivation/note in `GhanaLSS/_/CONTENTS.org`.)
2. **Framework representation of within-wave exposure**: should `food_acquired` carry a numeric `RecallDays` column (+ optional `Asks`) propagated through `visit` collapse (Option 1, preferred because it handles both GLSS3's field-protocol cluster exception and future within-wave variation cleanly), a string `RecallWindow` column (Option 2, aligning with `food_consumed`/`nonfood_expenditures` but requiring string parsing), or a `recall.yml` `stratum_exposures` map joined from `sample()` (Option 3, zero `food_acquired` hash movement but structurally unable to fix the 110 urban-coded 8-visit households unless keyed on cluster/schedule rather than `sample.Rural`)?
3. **Interaction with `s9bq1` / first-ask treatment**: GSS's `EXP10.DTA` and `EXP7.DTA` dropped the first ask (`s9bq1` / `s8hq3`) and annualized `q2..q10` over `27 d` (urban) / `12 d` (rural). `lsms_library`'s `food_acquired` retains all `10` urban / `7` rural asks (`30 d` / `14 d`, matching `recall.yml` and GH `#851` Charter §6: disclose first-ask bias, do not drop ask 1). Confirm keeping `30 d` / `14 d` as the denominator for all-asks `food_expenditures` / `food_quantities`.

---
### Phase 3 — verification (filled at task end)
- `_ghanalss_1991_stratum_recall_audit.stamp_recall_days` — `OK (anchored on §3, §4)`: stamps household-level `RecallDays` without altering production builders or cache hashes.
- `_ghanalss_1991_stratum_recall_audit.validate_single_valued_recall_days` — `OK (anchored on §3, §4)`: enforces finite, positive, single-valued `RecallDays` per `(t, i)` before `visit` collapse.
- `_ghanalss_1991_stratum_recall_audit.collapse_visit_with_recall_days` — `OK (anchored on §2, §5)`: reuses `transformations.food_expenditures_from_acquired` and `food_quantities_from_acquired` directly and attaches validated per-`(t, i)` `RecallDays`.
- `_ghanalss_1991_stratum_recall_audit.rescale_row_recall_to_period` — `OK (anchored on §2, §3, §5)`: reuses `recall.period_days`, `recall.PERIOD_TABLES`, and `recall.period_refusal`; divides flow columns by declared per-row exposure (never realized visit span) and writes JSON-serializable `attrs['period']`.
- `_ghanalss_1991_stratum_recall_audit.audit_stratum_coverage` / `audit_s0b_visit_schedule` / `audit_visit_slots` / `audit_pov_gh_annualization` / `simulate_period_conversion` / `run_held_audit` — `OK (anchored on §2, §3, §4)`: read-only sanctioned IO (`get_dataframe`, `countries_root`, `Wave('1991-92')`), zero non-`1991-92` reads, zero real household identifiers in outputs.

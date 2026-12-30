# Prior-Art Ledger — #2290 Tanzania Sub-District Coordinates on `household_geovariables` (`1b + 2b`)

**Search tier used:** ripgrep + git (floor), plus native inspection on the held read-only L1 blobs (`Tanzania/2008-15`, `Tanzania/2014-15-EXT`, `Tanzania/2019-20`, `Tanzania/2020-21`).

## §1 Task, restated

Under the maintainer's 2026-12-29 rulings (`1b` + `2b`) on GH `#2290`, extend Tanzania's registered `household_geovariables` table (`(t, i)`, no `v`, `materialize: make`) across all six survey rounds (`2008-09` through `2020-21`) to serve public producer-displaced coordinates (`Latitude`, `Longitude`, `OffsetBasis`) while leaving `plot_geovariables` strictly coordinate-free and W1–W3 only:

1. Serve directly released displaced coordinates from the held W1–W3 household geovariables files (`76/HH.Geovariables_Y1.dta`, `1050/HH.Geovariables_Y2.dta`, `2252/HouseholdGeovars_Y3.dta`) alongside their unchanged covariates (`11,895` rows).
2. Wire newly DVC-tracked WB 2862 `2008-15/Data/NPS-R4/npsy4.ea.offset.dta` (`419` EAs, md5 `502955f5f3985de52b78abf2abffbd80`, `12,171` bytes) onto `2014-15` Refresh households (`ha_07_1 == 2`, `3,352` rows) by exact `clusterid`.
3. Carry forward displaced coordinates for verified `same location` stayers only (via `tanzania_residence.derive_residence_status`) in `2014-15` Extended (`613` of `614` via `ha_09` + published W3 correction), `2019-20` (`446` of `611` under strict 2-step `same location` transitivity), and `2020-21` (`1,754` of `1,754` Refresh stayers via raw `y4_hhid` -> R4 Refresh `clusterid`), stamping registered `Derivation` keys with exact `derivation_inputs`.

## §2 Existing machinery (this task's area)

Inherits `STANDING.md §2` (`_finalize_result`, `get_dataframe`, `to_parquet`, `Wave._input_hash`, `Country._table_cache_hash`). Task-specific machinery:

| symbol | path:line | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `tanzania_geovariables.py` (`GeoSource`, `extract_native`, `bridge_native`, `build_geovariables`, `_serving_fields`) | `lsms_library/countries/Tanzania/_/tanzania_geovariables.py:21-415` | Source-allowlisted W1–W3 extraction, exact UPD `(round, r_hhid)` bridge, W3 correction, redacted `WaveSources.read` adapter | `tests/test_gh449_tanzania_geovariables*.py` | extend |
| `derive_residence_status`, `QUESTIONS`, `_codes`, `_ids` | `lsms_library/countries/Tanzania/_/tanzania_residence.py:130-162` | Authoritative `ResidenceStatus` classification (`same location` / `new location` / `unknown` / `not applicable`) from cover answer codes | `tests/test_gh2290_tanzania_household_residence.py` | reuse |
| `derive_corrected_y3_hhid` | `lsms_library/countries/Tanzania/_/tanzania_nps_plots.py` | Published UPD Basic Information Document p. 14 W3 HHID corrections (`1875-105 -> 1877-001`, `2431-105 -> 2432-006`) | `tests/test_gh449_tanzania_geovariables.py`, `tests/test_gh2097_tanzania_nps_plot_features.py` | reuse |
| `coordinates.withhold_zero_pairs` | `lsms_library/coordinates.py:117` (called in `lsms_library/country.py:6655`) | Read-path `(0, 0)` coordinate-pair withholding to NA + `attrs['coordinates_withheld']` ledger | `tests/test_gh1943*` | reuse (automatic via canonical `Latitude`/`Longitude`) |
| `LogicalTableWave` / `Logical Table Waves` | `lsms_library/_logical_waves.py`, `Tanzania/_/data_scheme.yml:4` | Logical wave eligibility inside shared physical folder `2008-15/` | `tests/test_gh449_tanzania_geovariables_serving.py` | extend (`household_geovariables` -> 6 waves; `plot_geovariables` unchanged) |
| `null_read_audit.audit_declared_columns` | `lsms_library/null_read_audit.py:249` | Site B check on required declared columns per wave (`LSMS_READ_STRICT=1`) | `tests/test_null_read_audit*` | reuse (W1–W3 covariates marked `optional: true` in `Tanzania/_/data_scheme.yml`) |
| `country._wave_leaf_make_digest` | `lsms_library/country.py` | SHA-256 operational digest of `Tanzania/_/Makefile` pinned by `Independent Wave Leaves` | `tests/test_gh2253_crop_make_script_pins.py`, `tests/test_gh1831_tanzania_*` | reuse (renew `make:` pin when updating `Makefile`) |

## §3 Definitions & conventions in force

- **Canonical `household_geovariables` schema**: `lsms_library/data_info.yml:544-620` (added optional `Latitude`, `Longitude`, `Derivation`; `OffsetBasis` spellings `household` / `enumeration area`, blank where no point or mixed without a per-row indicator).
- **Exact `(0, 0)` pair rule**: `lsms_library/coordinates.py` & `lsms_library/data_info.yml:984-1005` (GH `#1943`).
- **`ResidenceStatus == 'same location'`**: `lsms_library/countries/Tanzania/_/tanzania_residence.py` & `.coder/ledger/2290-tanzania-residence-plan.md` §3 — compares the form's original household against its recorded previous-round ID (`ha_09` / `y4_hhid`), never panel IDs, clusters, or districts.
- **UPD4 back-casting (`UPHI` vs `r_hhid`) & 59 Extended disputed-origin clusters**: `lsms_library/countries/Tanzania/_/CONTENTS.org:854-942` (`#uphi-backcasting`) and `CONTENTS.org:8074` (`#2591`).
- **Round 3 UPD correction on `0419-001`**: `lsms_library/countries/Tanzania/_/CONTENTS.org:8039` (`Released id 0419-001 (2014-15) is counted as found because its form still has 1875-105, which round 3's corrected key made 1877-001.`).
- **No undisplaced GPS ingestion**: `lsms_library/countries/Tanzania/_/CONTENTS.org:1994,2014,2037` — `2019-20` `HH_SEC_WQT` is NEVER read; only `2019-20/Data/HH_SEC_A.dta` and `2020-21/Data/hh_sec_a.dta` are accessed in the modern waves.
- **Derivation registry contract**: `lsms_library/derivations.py` & `Tanzania/_/derivations.yml` (per-donor-wave keys `point-carried-from-2012-13` and `point-carried-from-2014-15`, following `Burkina_Faso::cluster_features::panel-grappe-gps-from-2018-19` and `Uganda::cluster_features::point-from-2009-10`).

## §4 Invariants & assumptions

Inherits `STANDING.md §4`. Task-specific invariants:

- **No `v` baked into `household_geovariables`**: `data_info.yml:140`, `tests/test_no_v_join_declarative.py:33`.
- **`plot_geovariables` remains W1–W3 only and coordinate-free**: `Tanzania/_/data_scheme.yml`, `tests/test_gh449_tanzania_geovariables*.py`.
- **Empirical `OffsetBasis` discipline**: Stata labels establish `'EA Latitude Modified'` on W1 (`409` points / `409` clusters) and `'Modified Cluster Centroid GPS (Latitude)'` on W4 Refresh `npsy4.ea.offset.dta` (`419` EAs), so `OffsetBasis = 'enumeration area'` on `2008-09`, `2014-15` Refresh, and `2020-21`. W2 (`750` points: `409` shared + `341` singletons) and W3 (`1,602` points: `410` shared + `1,192` singletons) carry label `'GPS Latitude Modified'` with no per-row offset-type variable, so `OffsetBasis` stays `pd.NA` on `2010-11`, `2012-13`, `2014-15` Extended, and `2019-20`.
- **59 Round 4 Extended households disagree on `clusterid` across `UPHI` lines**: verified empirically (`0` Refresh disagreements on `clusterid`, `0` R4 disagreements on `ha_07_1`/`ha_09`/`ha_10`/`ha_11`). `_dedup_upd_r4` enforces `clusterid` agreement strictly on Refresh (`ha_07_1 == 2`) and residence-field agreement on all R4 rows.
- **Strict 2-step transitivity for `2019-20`**: `2014-15` Extended ships no GPS fix; carrying a `2012-13` point into `2019-20` requires `same location` in BOTH `2014-15` and `2019-20` (`446` of `611`; the `164` who moved/split off/were unknown in `2014-15` plus `1` without a W3 geovars row are excluded).
- **Pre-`id_walk` linkage via form-recorded `ha_09` / `y4_hhid`**: avoids the 31-household head-follows-split-off mismatch in `2020-21` (`1,754 / 1,754` match R4 Refresh).
- **Script-path literal DVC refs**: `2019-20/_/household_geovariables.py` and `2020-21/_/household_geovariables.py` pass literal relative `../../2008-15/Data/...` paths so `scan_script_data_refs` folds all upstream donor DVC checksums into each wave's cache hash.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| `same location` eligibility (`2014-15`, `2019-20`, `2020-21`) | reuse | `tanzania_residence.derive_residence_status` is the single tested rule for `#2290` |
| W3 HHID correction on `ha_09` (`1875-105 -> 1877-001`) | reuse | `tanzania_nps_plots.derive_corrected_y3_hhid` already implements UPD guide p. 14 |
| `(0, 0)` pair screening | reuse | `Country._finalize_result` invokes `coordinates.withhold_zero_pairs` automatically on `(Latitude, Longitude)` |
| W1–W3 bridge & checksum-verified reader | extend | `tanzania_geovariables.py` already enforces allowlist, MD5 pinning, and error redaction |
| R4 Refresh EA offset join & carry-forward builders | new (in `tanzania_geovariables.py`) | New functionality for `#2290` (`1b + 2b`); no existing cluster-offset join on Tanzania household geovariables |

## §6 Open questions for the human

- None. Maintainer rulings `1b + 2b` (2026-12-29) resolved all coordinate serving, `npsy4.ea.offset.dta` ingestion, and carry-forward scope questions. Note that applying the already-approved W3 correction (`1875-105 -> 1877-001`) to `0419-001`'s `ha_09` recovers 1 additional verified stayer in `2014-15` Extended (`613` vs `612`) and its continuation in `2019-20` (`446` vs `445`), matching `CONTENTS.org:8039` (`18,060` total rows).

---
### Phase 3 — verification

- `lsms_library/data_info.yml` (`Columns.household_geovariables.{Latitude,Longitude,Derivation,OffsetBasis}`) — `OK (anchored on §3)`: optional canonical columns matching `cluster_features` and enabling automatic GH `#1943` `(0, 0)` screening.
- `tanzania_geovariables.ClusterOffsetSource`, `R4_EA_OFFSET`, `build_r4_refresh_coordinates` — `OK (anchored on §2, §4, §5)`: checksum-pinned WB 2862 `npsy4.ea.offset.dta` join strictly onto Refresh (`ha_07_1 == 2`, `3,352` rows, `419` EAs, `OffsetBasis='enumeration area'`).
- `tanzania_geovariables.derive_point_carried_from_2012_13` & `inputs_point_carried_from_2012_13` — `OK (anchored on §2, §3, §4)`: reuses `tanzania_residence.derive_residence_status` and `derive_corrected_y3_hhid`; enforces 1-step (`613` in `2014-15` Extended) and strict 2-step (`446` in `2019-20`) transitivity.
- `tanzania_geovariables.derive_point_carried_from_2014_15` & `inputs_point_carried_from_2014_15` — `OK (anchored on §2, §3, §4)`: reuses `derive_residence_status` and links raw `y4_hhid` before `id_walk` (`1,754 / 1,754` in `2020-21`, recovering all `31` head-walked households).
- `2008-15`, `2019-20`, `2020-21` `_/household_geovariables.py` + `Makefile` + `data_scheme.yml` (`Independent Wave Leaves` make pin renewed) — `OK (anchored on §2, §4)`: all literal `.dta` refs fingerprinted, `plot_geovariables` untouched (`10,992` rows exact), `LSMS_READ_STRICT=1` clean, `dvc` and `make` backends identical, Uganda hashes untouched.

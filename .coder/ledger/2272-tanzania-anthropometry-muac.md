# Prior-Art Ledger — GH #2272 (`2272-tanzania-anthropometry-muac`)

> Per-task ledger inheriting the repo §0 baseline in `.coder/ledger/STANDING.md`.
> Scope: instrument, DDI, and cell-level audit of Tanzania `anthropometry.MUAC`
> across `2010-11` (NPS Round 2 in `upd4_hh_v.dta`), `2019-20` (`HH_SEC_V.dta`),
> and `2020-21` (`hh_sec_v.dta`), companion `Weight`/`Height` screening, and
> assessment of Site Q (`lsms_library/quantity_audit.py`) on `anthropometry`.

**Search tier used:** ripgrep + git floor (headless Savio compute worker; gitnexus not invoked).

## §1 Task, restated
Audit the served `Country('Tanzania').anthropometry()` table (registered in
`lsms_library/countries/Tanzania/_/data_scheme.yml`, grain `(t, i, pid)` with
`v` joined from `sample()` at API time; columns `Weight`, `Height`, `MUAC`)
across all six waves (`2008-09`, `2010-11`, `2012-13`, `2014-15`, `2019-20`,
`2020-21`) against the held raw sources (`upd4_hh_v.dta`, `HH_SEC_V.dta`,
`hh_sec_v.dta`), `household_roster` (`Age`, `Sex`, panel `UPI`), and held
documentation (`nps_upq_questionnaire.pdf`, `NPS_UPD_Basic_Information_Document.pdf`,
`ddi-documentation-english_microdata-3814.pdf`,
`nps_sdd_household_qx_final_english_.pdf`,
`tznps_sdd_2019_20_basic_information_document_updated_november_2022.pdf`,
`nps_wave_5_report.pdf`). Preserve served `Tanzania.anthropometry()` values
unchanged (Tier-C policy rulings belong to the maintainer); ship a pure
diagnostic audit module (`lsms_library/_tanzania_muac_audit.py`) and regression
suite (`tests/test_gh2272_tanzania_anthropometry_muac.py`) without moving any
cache hash.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `2008-15/_/anthropometry.py` | `lsms_library/countries/Tanzania/2008-15/_/anthropometry.py:1-78` | Reads `upd4_hh_v.dta` (`hv_06` Weight, `hv_07` Height, `hv_10` MUAC) for R1–R4, maps `UPI -> pid`, `r_hhid -> i`, writes `anthropometry.parquet` | yes (build/parity tests) | reuse (unchanged) |
| `2019-20/_/anthropometry.py` | `lsms_library/countries/Tanzania/2019-20/_/anthropometry.py:1-60` | Reads `HH_SEC_V.dta` (`hh_v05`, `hh_v06`, `hh_v09`) for 2019-20 | yes | reuse (unchanged) |
| `2020-21/_/anthropometry.py` | `lsms_library/countries/Tanzania/2020-21/_/anthropometry.py:1-52` | Reads `hh_sec_v.dta` (`hh_v05`, `hh_v06`, `hh_v09`) for 2020-21 | yes | reuse (unchanged) |
| `_/anthropometry.py` | `lsms_library/countries/Tanzania/_/anthropometry.py:1-80` | Concatenates wave parquets and runs `id_walk` on `i` | yes (`test_gh1287_tanzania_concatenator_refusal.py`) | reuse (unchanged) |
| `_/missing_codes.yml` | `lsms_library/countries/Tanzania/_/missing_codes.yml:10-20` | Decodes `upd4_hh_v.dta` `hv_10 == 77` as missing (Tier B, GH #2161 / PR #2248); 1 cell in `2014-15` (actually `Height == 77.0 == MUAC` on `UPI 35574`) | yes (`test_gh2161_census_code_values.py`) | reuse (unchanged) |
| `quantity_audit` constants | `lsms_library/quantity_audit.py:349-391` | Site Q upper/lower thresholds (`QUANTITY_OUTLIER_K=100.0`, `QUANTITY_MIN_CELL=30`, `QUANTITY_REFERENCE_QUANTILE=0.90`, `QUANTITY_REFERENCE_FLOOR=1.0`, `QUANTITY_LOW_REFERENCE_QUANTILE=0.10`) and `_SCREENED_COLUMNS` (`anthropometry` absent) | yes | reuse constants |
| `audit_tanzania_anthropometry_frame` / `audit_tanzania_anthropometry_waves` | `lsms_library/_tanzania_muac_audit.py` | Pure-DataFrame and held-wave diagnostics for MUAC/Weight/Height scale, copy, sentinel, omitted-decimal, longitudinal R2->R3 growth, and Site Q `p90` ratio math | new (`tests/test_gh2272_tanzania_anthropometry_muac.py`) | new (diagnostic-only) |

## §3 Definitions & conventions in force
- `anthropometry` schema: `lsms_library/countries/Tanzania/_/data_scheme.yml` (`index: (t, i, pid)`, `Weight: float`, `Height: float`, `MUAC: float`; `v` joined from `sample()` at API time per `STANDING.md §3`).
- `UPHI` vs `r_hhid` / `UPI` panel design: `lsms_library/countries/Tanzania/_/CONTENTS.org:850-945` and `2250-2370` (live `WAITING #114` tracks `UPHI` fan-out in household-level `upd4` files; `upd4_hh_v.dta` is individual-level keyed on `(round, r_hhid, UPI)` with no `UPHI`, so panel-line replication does not reach it).
- GH `#2161` Tier-B missing-code ruling: `lsms_library/countries/Tanzania/_/CONTENTS.org:6139-6158` and `lsms_library/countries/Tanzania/_/missing_codes.yml:10-20` (`hv_10 == 77` decoded missing in `upd4_hh_v.dta`, 1 cell in `2014-15`).
- Site Q contract: `lsms_library/quantity_audit.py:1-55` — pure reporting, never clips/rescales/drops, per-wave `(t)` comparison cell minimum `QUANTITY_MIN_CELL = 30` strictly positive values, `QUANTITY_OUTLIER_K = 100.0` against `max(p90+, 1.0)` (upper) and `p10+ / 100.0` (lower).
- Cache hash stability: `STANDING.md §2/§4`; pure diagnostics must not alter `Country('Tanzania')._table_cache_hash('anthropometry', waves)`.

## §4 Invariants & assumptions
- All repo-wide invariants in `STANDING.md §4` (sanctioned IO via `get_dataframe` / `Country` API, no `dvc` CLI, pandas 3.0 compliance).
- **No unilateral value mutation**: served `Tanzania.anthropometry()` values remain bit-for-bit identical until the maintainer issues cell-level rulings (especially `2010-11` `hv_10 / 10` vs `UPI=13713` `hv_10 == 20.0`, and the 11 `2019-20`/`2020-21` `MUAC > 30` cells).
- **Conflict avoidance**: `lsms_library/countries/Tanzania/_/CONTENTS.org` is NOT modified in git (open PR `#2686` touches it); proposed org text is delivered in the evidence directory.
- **Unprojected L1 sources**: `NPS-R2/HH_SEC_V2.dta`, `NPS-R2/NPS_Household_Qx_English_Year_2.pdf`, `TZA_2019_NPS-SDD_v06_M.xml`, `ddi-documentation-english_microdata-5639.pdf`, and `nps_household_qx_y5_final_.pdf` are not projected in this worker's read-only L1 subset; findings cite only held blobs actually inspected.
- **Round 1 MUAC absence**: `nps_upq_questionnaire.pdf` p. 134 confirms `hv_09` and `hv_10` are absent (hatched out) in Round 1 (`2008-09`), so 0 non-null MUAC values in `2008-09` is by survey design.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Served `Tanzania.anthropometry()` & `household_roster()` | reuse | Read-only through `Country('Tanzania')` API; zero cache-hash movement |
| Site Q constants (`QUANTITY_OUTLIER_K`, `QUANTITY_MIN_CELL`, quantiles, floor) | reuse | Imported directly from `lsms_library.quantity_audit` so ratio math cannot drift from Site Q |
| Pure anthropometry anomaly & scale classifier (`_tanzania_muac_audit.py`) | new | No existing module classifies whole-wave 10x mm scaling, height-copy, sentinel, multi-column omitted decimals, or longitudinal UPI MUAC growth |

## §6 Open questions for the human (maintainer Tier-C rulings)
1. **`2010-11` (`upd4_hh_v.dta` round 2 `hv_10`)**: Rescale the `2,775` rows with `hv_10 > 30` by `/ 10.0` (mm -> cm, confirmed by 100% integer share and `1,442` longitudinal R2->R3 `UPI` pairs showing median raw ratio `9.44x` and `+0.80 cm` growth under `/ 10.0`), OR leave native and document? Specifically, how to rule on the single sub-30 row `UPI = 13713` (`r_hhid = 0701004145001402`, Age 2, `Weight = 12.0`, `Height = 90.0`, `hv_10 = 20.0`, R3 `hv_10 = 15.2 cm`) — leave as `20.0`, mask as NA, or do NOT divide by 10 (which would produce an impossible `2.0 cm`)?
2. **`2019-20` (4 rows `> 30`) and `2020-21` (7 rows `> 30`) cell-level dispositions**:
   - `height_copy`: `2019-20` `0618-001-001` pid `23` (`Height == MUAC == 94.9`; parallel to `2014-15` `UPI = 35574` `Height == MUAC == 77.0` decoded under `#2161`) — mask or preserve?
   - `sentinel_code`: `2020-21` `3229-001-01` pid `3` (`MUAC == 99.0`) — add to `missing_codes.yml` (Tier B/C) or preserve?
   - `multi_column_omitted_decimal`: `2020-21` `3168-001-03` pid `4` (`149 / 751 / 163`), `4270-001-01` pid `10` (`3480 / 1401 / 165`, entire 9-member HH scaled 10x–100x), `7045-001-02` pid `7` (`85 / 181 / 137`, siblings 10x scaled) and `single_column_omitted_decimal` `4251-001-04` pid `3` (`9.6 / 80.4 / 138`) — preserve with diagnostic warning, mask, or rescale?
   - `impossible_high_ambiguous`: `2019-20` `31.1, 31.6, 51.1` and `2020-21` `32.6, 71.2` (plus low tail `<= 5 cm`: `2.0`, `1.0`, `0.5`, `0.0`) — preserve as reported?
3. **Screening mechanism for `anthropometry`**: Since Site Q's `K = 100 × p90+` fires `0` upper-tail rows across all 6 waves and all 3 columns (max ratios: MUAC `9.94x`, Weight `76.96x`, Height `59.33x`), should a dedicated physiological-bounds / cross-wave-scale anthropometry audit be added instead of registering `anthropometry` in `quantity_audit._SCREENED_COLUMNS`?

---
### Phase 3 — verification (filled at task end)
- `site_q_column_ratios` (`lsms_library/_tanzania_muac_audit.py`) — `OK (anchored on §2/§3/§5)`: reuses `quantity_audit` constants directly; computes exact per-wave `(t)` ratios without mutating input frames.
- `classify_muac_tail_rows` (`lsms_library/_tanzania_muac_audit.py`) — `OK (anchored on §3/§4/§5)`: deterministic, read-only classifier covering `mm_wave_low_exception`, `height_copy`, `sentinel_code`, `multi_column_omitted_decimal`, `single_column_omitted_decimal`, `impossible_high_ambiguous`, and `impossible_low`.
- `audit_tanzania_anthropometry_frame` / `audit_longitudinal_muac_growth` / `audit_tanzania_anthropometry_waves` (`lsms_library/_tanzania_muac_audit.py`) — `OK (anchored on §1/§4/§5)`: pure diagnostic helpers; `Country('Tanzania')._table_cache_hash('anthropometry', waves)` unchanged (`190f2b28130396cafeca6a7c162efa3963514e7b095e88ed068d5df9bb871a81`).
- `tests/test_gh2272_tanzania_anthropometry_muac.py` — `OK (anchored on §4)`: offline unit tests + `@pytest.mark.requires_s3` integration tests with zero undeclared `pytest.skip(...)` and zero mutations to served outputs.

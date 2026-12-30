# Prior-Art Ledger — GH #1951 (`1951-ghanalss-visit-status`)

> Per-task ledger inheriting the repo §0 baseline in `.coder/ledger/STANDING.md`.
> Scope: 7-wave `GhanaLSS` (`1987-88` through `2016-17`) visit-status and
> visit-date cover evidence inventory, independent cross-tabulation against
> Section 12A/9B purchase rows and Section 12B/8H own-production rows,
> verification of `1998-99` / `2012-13` `config-comment` protocols in
> `GhanaLSS/_/recall.yml`, and pre-ruling candidate refusal/degrade rules
> (split from GH `#1148`). Diagnostic-only; zero cache hashes moved, `period=None`
> preserved identically.

**Search tier used:** ripgrep + git floor (headless compute worker; gitnexus not invoked).

## §1 Task, restated
Inventory all held cover, Section-0, interview-result, and visit-date files
across all seven waves of `Country('GhanaLSS')` (`1987-88`, `1988-89`,
`1991-92`, `1998-99`, `2005-06`, `2012-13`, `2016-17`), verify independence
between cover visit records and served/raw food rows (separately for
`s == 'purchased'` in `Y12A`/`S9B`/`SEC9B`/`sec9b`/`g7sec9b_small` and
`s == 'produced'` in `Y12B`/`S8H`/`SEC8H`/`sec8h`/`g7sec8h`, while respecting
`1991-92` GLSS3's urban/rural stratification tracked under `#1083`), verify the
`1998-99` and `2012-13` `config-comment` recall records in
`lsms_library/countries/GhanaLSS/_/recall.yml`, and specify pre-ruling
candidate refusal/degrade rules without selecting any household-specific
denominator or mutating any `GhanaLSS` builder, YAML, `CONTENTS.org`, or cache
hash.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `recall_records`, `ask_shortfall`, `to_period`, `unavailable_reason` | `lsms_library/recall.py:670-965` | Wave-level `#851` `period=` rescaling and food-carrier shortfall proxy (`ask_shortfall`); explicitly states food rows alone cannot establish interview status | yes (`tests/test_recall_period.py`, `tests/test_recall_record.py`) | reuse (unchanged) |
| `GhanaLSS/_/recall.yml` | `lsms_library/countries/GhanaLSS/_/recall.yml:1-83` | Generated per-wave recall metadata (`1987-88`/`1988-89` 14d x 1; `1991-92` `within_wave_variation: stratum`; `1998-99` & `2012-13` `config-comment` 5d x 6; `2005-06` 3d x 10; `2016-17` 5d x 6) | yes (`tests/test_recall_record.py`) | reuse (read-only verification) |
| `visit_dates.py` (`build_visit_dates`, `inputs_glss4`, `inputs_glss5`) | `lsms_library/countries/GhanaLSS/_/visit_dates.py:1-200` | Chronology-only visit-index inference for GLSS4 (`SEC0A/B/C`) and GLSS5 (`sec0/secb0/secb1/secb2`) powering `interview_date`; dates only, not visit-result exposure | yes (`tests/test_ghanalss_interview_date.py`, `tests/test_ghanalss_visit_inference.py`, `tests/test_ghanalss_visit_derivations.py`) | reuse (unchanged) |
| `ghanalss.py` (`interview_date`, `i`) | `lsms_library/countries/GhanaLSS/_/ghanalss.py:14-48` | Shared `interview_date` hook (`melt_visit_intervals` / `visit_dates`) and `clust/nh` formatter | yes (`tests/test_ghanalss_interview_date.py`) | reuse (unchanged) |
| Wave `food_acquired.py` builders | `lsms_library/countries/GhanaLSS/*/_/food_acquired.py` | Build `(t, i, j, u, s, visit)` with calendar `visit` (`1` in 1987-89; `2..11` in 1991-92, 2005-06; `2..7` in 1998-99, 2012-13, 2016-17) | yes (`tests/test_ghanalss_visit_alignment.py`, `tests/test_ghanalss_12b.py`, `tests/test_ghanalss_8h_farmgate.py`) | reuse (unchanged) |
| `get_dataframe`, `get_data_file`, `format_id`, `countries_root` | `lsms_library/local_tools.py`, `lsms_library/data_access.py`, `lsms_library/paths.py` | Sanctioned data/file IO and canonical ID formatting (`STANDING.md §2/§4`) | yes | reuse |
| `_ghanalss_visit_status_audit.py` | `lsms_library/_ghanalss_visit_status_audit.py` | Unimported read-only 7-wave cover schema inventory, `(cover status/date) x (purchases / own-production)` cross-tabulation, and pre-ruling eligibility classifier | new (`tests/test_gh1951_ghanalss_visit_status.py`) | new (diagnostic-only) |

## §3 Definitions & conventions in force
- Canonical schema and sanctioned IO: `STANDING.md §§3-4` and `lsms_library/data_info.yml`.
- Burkina Faso `#1148` interview-status principle: `.coder/ledger/1148-burkina-interview-status.md` and `.coder/ledger/1999-food-visit-evidence.md` — *"A food-row count cannot count interviews."* Accepted status counts even with zero food rows; missing/blank/conflicting/non-accepted status with positive food cannot be resolved silently; `period=None` remains unchanged.
- GhanaLSS repeated-visit design and calendar-visit convention: `lsms_library/countries/GhanaLSS/_/CONTENTS.org:1381-2061`:
  - `1987-88` & `1988-89`: two contacts ~14d apart; `Y12A` purchases asked once at Round 2 (`visit=1` single-recall convention; 2-week fallback if `<7d` or `>21d`); `Y12B` own production has **no** visit recall window (12-month months x frequency x value-per-occasion, served derived via `GhanaLSS::food_acquired::12b-fortnight`).
  - `1991-92` (GLSS3): stratified (`#1083`) — 8 rural visits (7 asks x 2d = 14d, unaided) vs. 11 urban visits (10 asks x 3d = 30d, diary-assisted), with `11` of `100` `loc2`-urban clusters executing the 8-visit rural fieldwork schedule; `S8H` is price-padded across all 10 visit rows (`s8hq14`) so only `Quantity > 0` indicates visit consumption.
  - `1998-99` (GLSS4), `2012-13` (GLSS6), `2016-17` (GLSS7): 7 visits, 5-day spacing, 6 consumption asks (`visit=2..7`).
  - `2005-06` (GLSS5): unstratified 11 visits, 3-day spacing, 10 consumption asks (`visit=2..11`, both 9B `s9bq1..10` and 8H `s8hq3..12`).
- GhanaLSS cover-page gaps & interview-date wiring: `lsms_library/countries/GhanaLSS/_/CONTENTS.org:5372-5431` and `5911-6252` (4 interviewed HHs absent from `Y00A` in 1987-89; 29 `S0A` HHs absent from `POV_GH` in 1991-92; 10 key mismatches between `SEC0A` and `SEC0B` in 1998-99; GLSS4/5 anchored-chronology `interview_date`).
- Prior September 2026 visit-date survey: `slurm_logs/2026-09-11_ghanalss_visit_dates/{FINDINGS,1987-88..2016-17}.org` (inventoried visit dates and NSO data requests, without `#1148`-style status-by-food cross-tabulations).

## §4 Invariants & assumptions
- All repo-wide invariants in `STANDING.md §4` (sanctioned IO only via `get_dataframe`/`get_data_file`, no `dvc` CLI, no direct binary Stata readers, pandas 3.0 compliance, explicit `encoding="utf-8"` on text reads).
- **Zero cache-hash movement**: `_ghanalss_visit_status_audit.py` is unimported by all production code and unregistered in `_BUILD_TRANSFORMS`; no `lsms_library/countries/GhanaLSS/` builder, YAML, or `CONTENTS.org` is modified in git.
- **No household-specific denominator selected**: this audit is strictly pre-ruling; `period=None` and existing `#851` wave-level `period=` behavior are preserved identically.
- **Strict module separation**: purchase (`12A`/`9B`) and own-production (`12B`/`8H`) exposure are evaluated separately (essential for `1987-88`/`1988-89` where `12B` has no visit recall window, and for `1991-92`..`2016-17` where `9B` includes non-food items and `8H` has a 12-month screener `s8hq1`).
- **Privacy & portability**: zero real household identifiers and zero machine-local paths appear in tracked files (`.coder/ledger/`, `lsms_library/`, `tests/`).

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Source `.DAT`/`.DCT`/`.DTA` reading and ID normalization | reuse (`get_dataframe`, `get_data_file`, `format_id`, `countries_root`) | Sanctioned IO; guarantees format-105 missing-double handling and `LSMS_COUNTRIES_ROOT` respect |
| Wave-level recall metadata & shortfall proxy | reuse (`recall.recall_records`, `recall.ask_shortfall`) | Read-only comparison against held cover files without duplicating recall parsing |
| 7-wave cover-status x food cross-tabulator & pre-ruling refusal classifier | new (`lsms_library/_ghanalss_visit_status_audit.py`) | No existing module cross-tabulates cover visit status/dates separately against 9B/12A purchases and 8H/12B own production across all 7 GhanaLSS waves |

## §6 Open questions for the human (maintainer rulings required before any household-level `period=` implementation)
1. **Waves lacking independent per-visit status (`1987-88`, `1988-89`, `2016-17`)**:
   - `1987-88` (`Y00A` dates only, no Section 0B) and `2016-17` (`g7sec0.hhstatus` binary summary only) cannot support a per-visit exposure count. Should they remain on wave-level declared fallback, or should `2016-17` `hhstatus == 0` (`218` HHs, of which `151` have positive 9B purchases and `5`/`12` report all 6 visits) refuse or degrade?
   - `1988-89` carries Section-12 status in `Y00B` (`3,088` `RESULT1 == 1` complete, `98` `RESULT1 == 2` partial completed on check-up `RESULT2 == 1`, `8` missing `SECTION == 12` in `Y00A`, `2` missing `Y00A` altogether), while `12B` own production has no visit recall window. Confirm whether `1988-89` stays wave-level declared only.
2. **Stratified `1991-92` (GLSS3, coupled to `#1083`)**:
   - `11` of `100` `loc2`-urban clusters (`110` HHs) ran the 8-visit, 2-day rural schedule (median step `2.0` days vs. `3.0` for the other `89` urban clusters), `vr` is blank on `12,622` positive-purchase slots (`9,582` urban + `2,831` rural + `209` other), `29` `S0A` HHs lack `POV_GH`, and `9` purchase / `14` own-production slots appear in structurally-absent rural visits `9..11`. Must `#1083` resolve cluster fieldwork schedule assignment before `#1951` can touch GLSS3?
3. **Shifted / duplicated `1998-99` (`SEC0B`)**:
   - `1,902` households have `visitcd` `1..6` only (`1,892` with positive visit-7 `s9bq6` purchases), `148` households have duplicate `visitcd` slots, `10` households mismatch `SEC0A` keys, and `SEC0C` disagrees with `SEC0B` on `177` overlapping `(visitcd 2, 3)` results. Should raw `SEC0B` be refused for household exposure, or could anchored chronology (`visit_dates.py`) be paired with a ruling for its `4,344` unresolved slots (`4,277` with positive purchases)?
4. **Status-bearing Part B grids (`2005-06`, `2012-13`) — semantics of `partial` (`2`) and `discontinued` (`3`)**:
   - In `2012-13` `PARTB/secb2`, `66` of `86` `vres == 3` (`discontinued`, concentrated at visits 4–5 for Sections 8/10 non-applicability) and `513` of `521` `vres == 2` (`partial`) carry positive 9B purchases (and `33` / `241` carry positive 8H own production); in `2005-06`, `652` of `820` `partial`, `6` of `47` `discontinued`, `142` of `241` missing slots, and `77` of `78` duplicate slots carry positive 9B purchases. Does a maintainer ruling treat `partial` / `discontinued` as a completed food ask, a refused household, or wave-level fallback?
5. **Upgrading `1998-99` and `2012-13` `recall.yml` rung (`config-comment` -> `questionnaire`)**:
   - Held cover files verify `5.0`-day spacing (`96.5%` / `98.0%` exact 5d in `1998-99` `SEC0B`/`SEC0C`; `95.9%` in `2012-13` `PARTB/secb2`), and held docs (`1998-99` Interviewer Manual pp. 8–9, 15, 50; `2012-13` Main Report Appendix 1 §4 PDF p. 222 & Part B Questionnaire) confirm 7 visits / 6 asks (with the `1998-99` manual p. 50 6-day first-ask wording caveat). Should those two rows be promoted in `.coder/coverage/food_recall.csv` in a separate follow-up PR?

---
### Phase 3 — verification (filled at task end)
- `wave_cover_schema_inventory` (`lsms_library/_ghanalss_visit_status_audit.py`) — `OK (anchored on §1/§3)`: pure 7-wave metadata table matching `GhanaLSS/_/recall.yml` and held cover files without touching any config or cache hash.
- `normalize_per_visit_cover` & `cross_tabulate_visit_status_vs_food` (`lsms_library/_ghanalss_visit_status_audit.py`) — `OK (anchored on §3/§4/§5)`: vectorized, read-only, non-mutating cross-tabulation separating purchases from own production, respecting `strata`/`slot_split_visit` for GLSS3, and measuring both `#1148` directions explicitly.
- `cross_tabulate_hh_summary_vs_food` (`lsms_library/_ghanalss_visit_status_audit.py`) — `OK (anchored on §3/§4/§5)`: household-grain cross-tabulation for `1987-88`, `1988-89`, and `2016-17`.
- `evaluate_pre_ruling_exposure_eligibility` (`lsms_library/_ghanalss_visit_status_audit.py`) — `OK (anchored on §4/§6)`: classifies pre-ruling refusal/degrade verdicts separately for `purchased` and `produced` without selecting any household-specific denominator.
- `audit_wave_*` & `audit_ghanalss_visit_status_all_waves` (`lsms_library/_ghanalss_visit_status_audit.py`) — `OK (anchored on §2/§4/§5)`: sanctioned IO only (`get_dataframe`, `get_data_file`, `countries_root`, `format_id`), explicit `encoding="utf-8"`, zero real household IDs returned, unimported by production builders, unregistered in `_BUILD_TRANSFORMS`, zero cache-hash movement.
- `tests/test_gh1951_ghanalss_visit_status.py` — `OK (anchored on §4)`: offline synthetic unit tests, AST + `_BUILD_TRANSFORMS` closure + deterministic 64-hex hash checks (no hardcoded hashes, no undeclared `pytest.skip`), and `@pytest.mark.requires_s3` 7-wave held-data verification assertions.

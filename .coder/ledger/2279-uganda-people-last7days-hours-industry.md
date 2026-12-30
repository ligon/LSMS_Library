# Prior-Art Ledger -- GH #2279 (`Uganda` `people_last7days` hours & industry)

> Per-task ledger. Inherits `.coder/ledger/STANDING.md`, `AGENTS.md`, and
> `lsms_library/data_info.yml`. Scope: Tier-C design and 8-wave empirical audit
> (`2005-06` `GSEC7`/`GSEC7B` and `2009-10`..`2019-20` `GSEC8`). Served
> `Country('Uganda').people_last7days()` is intentionally UNMODIFIED (`0`
> Uganda cache hashes moved) pending maintainer Tier-C sign-off.

**Search tier used:** ripgrep + git floor (GitNexus not invoked).

---

## §1 Task, restated

Design and empirically audit how Uganda's eight waves (`2005-06` `GSEC7`/`GSEC7B`
and `2009-10`..`2019-20` `GSEC8`/`GSEC8_1`/`gsec8`) map onto `people_last7days`
7-day activity hours (`farm_hrs`, `SB_hrs`, `wage_hrs`) and coarse ISIC sector
(`industry` and `wage_industry`), following Malawi and Tanzania as precedents
while respecting Uganda's two-job-slot questionnaire architecture, the GH #2183
person-level work flags (`wage_work`, `SOB_work`, `farm_work`, `working_age`),
and Uganda's "a blank is not a zero" rule (GH #2182). Determine whether
`2005-06`'s non-activity-specific 7-day totals (`hh7q10a`–`hh7q16a`) should be
left `NA` (Option 1, recommended conservative) or attributed to single-activity
workers only under a registered derivation (Option 2).

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `PEOPLE_LAST7DAYS_SOURCES`, `people_last7days_for_wave`, `_stated_ages` | `lsms_library/countries/Uganda/_/uganda.py:338-438` | Builds Uganda's served `(t, i, pid)` GH #2183 nullable boolean flags (`wage_work`, `SOB_work`, `farm_work`, `working_age`) across all 8 waves | `tests/test_gh2183_uganda_people_last7days.py` | **reuse** (prototype calls `people_last7days_for_wave` directly) |
| `_people_last7days_block`, `assemble_people_last7days`, `_industry_label`, `derive_partial_sum_hours` | `lsms_library/countries/Malawi/_/malawi.py:7268-7469` | Malawi precedent: direct per-activity 7-day hours summed with `min_count=1` (registered as `Malawi::people_last7days::partial-sum-hours`), `wage_industry` from `hh_e20b` (7 labels incl. `Other`; NA in 2024-25) | `tests/test_gh1275_malawi_people_last7days.py` | **model / cite** |
| `people_last7days_for_wave`, `_industry_from_isic` | `lsms_library/countries/Tanzania/_/tanzania.py:2185-2287` | Tanzania precedent: direct per-activity 7-day hours zeroed where matching flag is False or `working_age` is False; `industry` from `hh_e31b_2` (6 ISIC Rev 4 classes, gated to wage workers `hh_e28==1`) | Tanzania `people_last7days` tests | **model / cite** |
| `people_last7days_from_s3q` (`hrs_mode='joblogic'`) | `lsms_library/countries/Nigeria/_/nigeria.py:4202-4244` | Nigeria W1/W2 precedent for 2-job-slot hours fallback (coarse priority split; NOT recommended for Uganda because Uganda carries explicit job-status codes `q22`/`q41`) | Nigeria tests | **contrast / cite** |
| `labor_for_wave`, `derive_last_week_hours` | `lsms_library/countries/Uganda/_/uganda.py` (see `Uganda/_/CONTENTS.org:10246-10287`, `Uganda/_/derivations.yml:275-303`) | Already sums 2018-19 / 2019-20 main-job daily cells `s8q36a..g` as `Uganda::labor::last-week-hours` and notes `s8q43a..g` pools all non-main jobs ("OTHER JOBS") | `tests/test_gh2182_uganda_earnings_set_rate.py` | **cite** (consistent daily sum semantics) |
| `UGANDA_GSEC8_HOURS_INDUSTRY_SOURCES`, `harmonize_uganda_isic`, `map_uganda_hours_and_industry`, `audit_wave`, `audit_all_waves` | `lsms_library/_uganda_gsec8_hours_industry_audit.py` | Unimported read-only prototype mapper and 8-wave empirical diagnostic for GH #2279 | `tests/test_gh2279_uganda_gsec8_hours_industry.py` | **new** (read-only design prototype; zero Uganda hashes moved) |

## §3 Definitions & conventions in force

- **`people_last7days` index & flag contract**: `(t, v, i, pid)` canonical index
  (`lsms_library/data_info.yml:153-160, 2231-2258`); `farm_work`, `SOB_work`,
  `wage_work`, `working_age` are nullable `boolean` (GH #2184 / #2183).
  `Derivation` is declared in canonical `data_info.yml` only, never in a
  country `data_scheme.yml`.
- **Uganda `people_last7days` (GH #2183, PR #2243)**:
  `Uganda/_/CONTENTS.org:10357-10423` and `.coder/ledger/sweep-agw-uganda-20261221.md`
  (§6 Q4–Q8). Skipped questions stay `NA`; `SOB_work = Q6 OR Q8` (`hh7q4` in
  `2005-06`); `working_age` uses the form floor (`5` in `2005-06`..`2011-12`,
  `10` from `2013-14`, with `2011-12` age `99` without birth year treated as
  unknown per GH #2068 U14). `2013-14` `GSEC8_1` holds 2,872 children aged 5–9
  with blank screens (`working_age=False`). `2018-19` `GSEC8` omits members
  under 16 (GH #2278: minimum roster age 16; 3,252 roster members aged 10+
  absent).
- **Uganda "a blank is not a zero" (GH #2182)**:
  `Uganda/_/CONTENTS.org:10004-10105` and `Uganda/_/derivations.yml:36-119`.
  Supplying `0` from an explicit `No` screen requires a registered derivation
  key (`gate-zero`), never silent zero-filling of unasked blanks.
- **Uganda `labor` last-week hours (GH #2182 stage 2 B1)**:
  `Uganda/_/CONTENTS.org:10246-10287`. Main-job daily grid `Q36A-G` is Monday–
  Sunday in 2019-20 and Sunday–Saturday in 2018-19 (both last 7 days); secondary
  daily grid `s8q43a..g` in 2018-19/2019-20 is labelled `"OTHER JOBS"` and pools
  every job except the main one.
- **Malawi / Tanzania industry taxonomy**:
  `Malawi/_/categorical_mapping.org:992-1018` (`Agriculture`, `Fishing`,
  `Mining`, `Manufacturing`, `Construction`, `Services`, `Other`) and
  `Tanzania/_/tanzania.py:2192-2205` (same 6 classes without `Other`). Note
  column-name split across `Feature('people_last7days')`: Malawi uses
  `wage_industry`, Tanzania and Ethiopia use `industry` (both gated to wage
  workers), and Nigeria uses `Industry`.

## §4 Invariants & assumptions

Inherits `STANDING.md §4` (sanctioned IO only via `get_dataframe`, pandas 3.0
nullable dtypes, never bake `v`, never mutate caches or run `dvc` CLI).

Task-specific findings and invariants from the 8-wave empirical audit:

1. **Zero cache-hash movement prior to Tier-C sign-off**:
   `lsms_library/_uganda_gsec8_hours_industry_audit.py` is unimported by
   `Uganda/_/uganda.py` and every wave script (`0/37` Uganda country hashes
   and `0/221` Uganda wave hashes moved).
2. **Two-job-slot ceiling vs 3-activity workers**:
   Unlike Malawi and Tanzania (activity-dedicated hours questions), Uganda's
   `2009-10`..`2019-20` `GSEC8` records hours for **at most 2 job slots** (main
   `Q36A-G` + secondary/other `Q43` / `Q43A-G`), while **308** person-waves
   across `2009-10`..`2019-20` (`78 / 70 / 40 / 34 / 24 / 33 / 29`; plus `63`
   in `2005-06`) report all 3 flags (`wage_work`, `SOB_work`, `farm_work`) True.
   In `2009-10`..`2015-16` their 3rd activity is unmeasured (`NA`); in
   `2018-19`..`2019-20` `s8q43a..g` pools all non-main jobs under the 2nd job's
   status `s8q41`.
3. **Apprentices (`q22/q41 == 5`) and Other (`q22/q41 == 96`)**:
   Outside `{wage_work, SOB_work, farm_work}` (Uganda has a separate screen
   `Q10` for apprentices: `246` main-job and `30` secondary-job rows across
   2009-10..2019-20, plus `14` main and `14` secondary `96=Other` in
   2010-11/2011-12). Pure status routing leaves them unbucketed (`NA`).
4. **Cross-wave temporary-absence (`Q15 == 1`) asymmetry**:
   - `2009-10`, `2013-14`, `2015-16`, `2019-20`: `q22` populated AND `q36a..g = 0`.
   - `2011-12`: `948` of `953` rows with `h8q22` populated and `h8q36a..g` ALL
     BLANK are `h8q15 == 1`.
   - `2018-19`: `449` of `452` rows with `s8q36a..g = 0` and `s8q22` BLANK are
     `s8q15 == 1`.
5. **Four distinct ISIC coding regimes across the 8 waves**:
   - `2005-06` (`GSEC7B.h7bq4b`) and `2009-10` (`GSEC8.h8q20b`/`h8q39b`):
     3-digit numeric ISIC Rev 3.1 (leading zero dropped, `div = code // 10`),
     with `15` malformed/sentinel rows across both waves (`6` in 2005-06; `7`
     main incl. `999` + `2` sec in 2009-10).
   - `2010-11` and `2011-12` (`GSEC8`): dual columns — `h8q20b`/`h8q39b`
     (`df_HHANNEXA`, 1–17 ISIC Rev 3.1 sections) AND `h8q20a`/`h8q39a`
     (`df_HHANNEXB`, 3-digit ISIC Rev 3.1). Agreement is **99.94%** (2010-11)
     and **99.92%** (2011-12); fallback to `h8q20a` adds `44` / `103` rows with
     zero unmapped codes.
   - `2013-14` (`GSEC8_1`) and `2015-16` (`gsec8`): string-typed 4-digit ISIC
     Rev 4 (`h8q20B`/`h8q39B`, leading zero dropped, `div = code // 100`) plus
     two non-numeric UBOS sentinel strings: `'Y9998'` (`92` main / `48` sec in
     2013-14; `118` / `36` in 2015-16) and `'Z9999'` (`138` / `22`; `9` / `5`).
   - `2018-19` (`GSEC8`) and `2019-20` (`HH/gsec8`): 4-column hierarchical ISIC
     Rev 4; **`h8q20b_twoDigit` / `h8q39b_twoDigit`** (`1..99`) separates
     `Agriculture` (`1, 2`) from `Fishing` (`3`), whereas `oneDigit` (`11111`)
     lumps Section A together. Zero unmapped codes.
6. **Hours quality & sentinels**:
   - **No `99` or `999` sentinel codes in hours**: all 12 rows with main total
     `== 99` across `2005-06`..`2015-16` are genuine sums of 7 daily cells
     (`12–18 hrs/day`); zero daily cells equal `99` or `999`; zero secondary
     totals equal `99` or `999`.
   - **Daily > 24 exists ONLY in `2009-10`** (`21` rows, up to `95` in a single
     day cell; includes weekly totals entered in one day cell like `[0,0,0,0,0,0,42]`).
   - **Combined main+secondary > 168**: only `6` person-waves across all 8 waves
     (`2` in 2009-10, `2` in 2010-11, `1` in 2015-16, `1` in 2018-19; `4` of
     these are same-bucket `SB+SB` yielding `SB_hrs > 168`).
7. **2005-06 `GSEC7B` has 1 duplicate `(HHID, PID)`**: one copy is completely
   blank and the other carries valid `h7bq2`/`h7bq4b`. Deduplication keeps the
   non-blank row and refuses genuinely conflicting duplicates.
8. **`2009-10`..`2015-16` `h8q65` (domestic agriculture time-use)**:
   Lives in the domestic/own-use block (`h8q59..h8q66_1`: firewood, water,
   construction, milling, agriculture, hunting/fishing), absent in 2018-19 and
   2019-20, and non-zero for 183–338 people/wave with `farm_work == False`.
   Not a substitute for `Q36`/`Q43`.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| `#2183` flags (`wage_work`, `SOB_work`, `farm_work`, `working_age`) | **reuse** `uganda.people_last7days_for_wave` | Already tested and pinned on all 8 waves (`STANDING.md §5`) |
| Raw `.dta` reading and ID formatting | **reuse** `local_tools.get_dataframe`, `format_id`, `paths.countries_root` | Sanctioned IO (`STANDING.md §4`) |
| 6-class coarse ISIC industry taxonomy | **extend** Malawi/Tanzania mapping across 4 Uganda ISIC regimes | Uganda uses Rev 3.1 3-digit, Rev 3.1 1–17 section, Rev 4 4-digit, and Rev 4 2-digit; prototype also avoids Tanzania's div 38–39 gap |
| 2-job-slot hours routing & 8-wave empirical diagnostic | **new** `lsms_library/_uganda_gsec8_hours_industry_audit.py` | Neither Malawi nor Tanzania has Uganda's 2-job-slot status routing (`Q22`/`Q41`) or 4-regime ISIC structure; kept unimported until Tier-C ruling |

## §6 Open questions for the human (Tier-C maintainer rulings needed on GH #2279)

1. **D1 — Job-status routing rule (`2009-10`..`2019-20`)**:
   - **Option A (Recommended — pure status)**: `1 -> wage_hrs`, `{2, 3, 4} -> SB_hrs`,
     `6 -> farm_hrs`, `{5, 96} -> unbucketed (NA)`. Main + secondary in the same
     bucket sum (`min_count=1`, registered derivation like Malawi's
     `partial-sum-hours`). Faithful to recorded `Q22`/`Q41`.
   - **Option B (Status + ag-sector disambiguation)**: Reclassify paper-wave
     `q22/q41 in {2, 3, 4}` with Agriculture/Fishing industry AND
     `farm_work=True & SOB_work=False` to `farm_hrs` (reduces `SOB_work=False`
     positive `SB_hrs` from `351/260/174` to `122/45/78` in `2009-10`..`2011-12`
     and recovers `+215/+206/+91` `farm_work=True` rows, but requires a
     cross-variable modeling override).
2. **D2 — Unrouted / non-worker hours (`NA` vs registered `gate-zero`)**:
   - **Option A (Recommended — `NA`)**: Serve recorded job hours only (`0` only
     when a routed job slot recorded `0`, e.g., temporary absence); unrouted
     buckets stay `NA`. Consistent with Uganda GH #2182 ("a blank is not a
     zero") and Malawi.
   - **Option B (`gate-zero` 0)**: Fill `0.0` where matching `*_work == False`
     under a registered derivation key (Tanzania parity; note 3-activity
     workers whose 3rd flag is `True` still stay `NA`!).
3. **D3 — `2005-06` `GSEC7` daily hours (`hh7q10a`–`hh7q16a`)**:
   - **Option 1 (Recommended conservative)**: Leave `farm_hrs`/`SB_hrs`/`wage_hrs`
     `NA` in `2005-06` (declare `not-asked` in `Uganda/_/absent_columns.yml`),
     while serving `2005-06` `industry` / `wage_industry` from `GSEC7B`.
   - **Option 2 (Single-activity attribution, registered derivation)**: Serve
     `sum(hh7q10a..hh7q16a)` ONLY for the `6,052` (`84.4%`) single-activity
     workers (`4,275` farm-only, median 16h; `883` SB-only, 41h; `894`
     wage-only, 44h), leaving the `1,116` (`15.6%`) multi-activity workers `NA`.
4. **D4 — Industry column schema (`industry` + `wage_industry`, Utilities, and
   unknown/sentinel codes)**:
   - Serve **both** `industry` (main job, all workers, all 8 waves: `6,702–8,796`
     rows/wave) **and** `wage_industry` (main if `q22==1` [or `h7bq2 in 4..7`
     in 2005-06], else secondary if `q41==1`: captures `+17–30%` additional wage
     workers whose main job is farm/SB, `1,236–1,637` rows/wave).
   - Fold Utilities (`Rev 3.1 div 40–41 / sec 5`, `Rev 4 div 35–39`; `85`
     main-job rows across 8 waves) into `Manufacturing` (Malawi/Tanzania parity,
     closing Tanzania's `38–39` gap) OR into `Services` OR keep `'Utilities'`.
   - Map `Y9998`, `Z9999`, `999`, and the 14 truncated codes to `NA` (recommended)
     or `'Other'` (Malawi style).
5. **D5 — Hours outliers (`2009-10` 21 rows with daily `>24`, and 4 same-bucket
   `SB_hrs > 168`)**:
   - Serve as recorded (consistent with Malawi Site-Q / Uganda `#2230`
     "served as recorded") vs cap/mask daily `>24` or weekly `>168`.
6. **D6 — `2018-19`/`2019-20` `s8q43a..g` ("OTHER JOBS") caveat**:
   - Accept attributing `s8q43a..g` to `s8q41`'s bucket (documented in
     `derivations.yml` / `CONTENTS.org`; affects at most the `33` / `29`
     3-activity workers in `2018-19` / `2019-20`) vs leaving secondary hours
     `NA` for 3-activity rows in those two waves.

---
### Phase 3 — verification

- `UGANDA_GSEC8_HOURS_INDUSTRY_SOURCES` — `OK (anchored on §2, §4)`: verified
  against all 8 held Uganda waves; reuses `uganda.PEOPLE_LAST7DAYS_SOURCES` keys.
- `harmonize_uganda_isic` — `OK (anchored on §3, §4)`: covers all 4 Uganda ISIC
  regimes plus `Y9998`/`Z9999`/`999` sentinels; avoids Tanzania's div 38–39 hole.
- `map_uganda_hours_and_industry` — `OK (anchored on §2, §4, §5)`: delegates
  GH #2183 flags to `uganda.people_last7days_for_wave`, keeps nullable dtypes,
  unimported by builders (`0/37` country hashes and `0/221` wave hashes moved).
- `audit_wave` / `audit_all_waves` — `OK (anchored on §4, §5)`: uses sanctioned
  `get_dataframe` only; pinned against held L1 cache in
  `tests/test_gh2279_uganda_gsec8_hours_industry.py`.

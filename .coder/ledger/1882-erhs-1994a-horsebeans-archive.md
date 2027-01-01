# Prior-Art Ledger — #1882 ERHS 1994a Horse Beans, Raw Archive & Harvest Reference Period

> Per-task ledger. Inherits `STANDING.md` (§0) and builds directly on
> `.coder/ledger/1882-2067-ethiopiarhs.md` (PR `#2682`). Country paths below
> are relative to `lsms_library/countries/EthiopiaRHS/`.

**Search tier used:** ripgrep + git at `c0d350ba1` (`github/development` `6b97e0b5a`).

## §1 Task, restated

Audit the empirical residual of GH `#1882` for `EthiopiaRHS` wave `1994a`
(`crop_production` served from `1994a/Data/area_output_94.tab`, 9 crops,
`3,404` rows) without mutating any served table, country module or YAML config
(`0` cache hashes moved; `EthiopiaRHS/_/CONTENTS.org` carries a dated note):

1. Inventory every `.dvc`-tracked `.dta`, `.tab`, `.SPS`, and `.pdf` across
   `EthiopiaRHS` (`1989`–`2009` plus country-root `_dataverse_archive.dvc`) and
   classify each blob's availability in the admitted L1 cache.
2. Audit all held Round-1 agricultural/food/price files (`area_output_94.tab`,
   `land1all.tab`, `demo123.dta`, `food1.dta`), SPSS recode scripts
   (`Codepridp1item1234.SPS`, `Codepridc1item1234.SPS`, `Codeunit1.SPS`,
   `Codeunit1unit1234.SPS`), and sibling `area_output_*` Stata headers. The
   module does not read `price1234_rev.tab`, `Landconversion.SPS` or `Mergeconvfac.SPS`.
3. Reconcile `area_output_94.tab` (`*ha94`, `*prd94`, `*yld94`, `_merge`) with
   `land1all.tab` (`q21_8a..v`, `q21_2` season indicator) and `demo123.dta`
   (`1,480` sample households), and quantify `1994a` Horse Beans (`code 9`) and
   pulses (`codes 13, 14, 24, 31, 32, 60, 64`) in the plot listing and `food1.dta`
   own-production cross-coverage.
4. Record the harvest windows the questionnaire asks about (Ethiopian Calendar
   Meher 1986 EC vs Belg 1985 EC; annual vs permanent crops), separately from what
   the released totals state, from
   `1994a/Documentation/ERHS_hhquestionnaire_1994a.pdf`,
   `Overview and Acknowledgements and Data Description.pdf`, Stata file headers,
   and empirical Belg-only (`q21_2 == 2`) vs Meher (`q21_2 in {1, 3}`)
   reconciliation.
5. Check availability of `_dataverse_archive/r1p2s4t5.tab` (tracked in
   country-root `_dataverse_archive.dvc`, md5 `109ab1bf475b0ae025e3ebbb5fdf83e3.dir`,
   251 files) and provide pure-DataFrame reconciliation helpers ready to run as
   soon as `_dataverse_archive.dvc` is projected into L1.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `crop_production`, `_CROP_LABELS`, `i` | `_/ethiopiarhs.py:86-114,724-785` | Melts wide 9-crop `area_output_*` to `(t, i, j, u)` with `u='Kg'` | `tests/test_gh1882_2067_ethiopiarhs.py` | reuse read-only (do not edit) |
| `1994a` `crop_production`, `plot_features`, `food_acquired`, `sample` specs | `1994a/_/data_info.yml:14-269` | Wave declarations for `demo123`, `food1`, `land1all`, `area_output_94` | `tests/test_gh1882_2067_ethiopiarhs.py` | reuse read-only (do not edit) |
| `local_tools.get_dataframe` | `lsms_library/local_tools.py` | Sanctioned L1 reader (refuses untrusted in-tree raw sources) | `STANDING.md §2` | reuse |
| `paths.countries_root`, `paths.data_root` | `lsms_library/paths.py` | Authoritative country-tree and L1 data-root paths | `STANDING.md §2` | reuse |
| `tests/test_gh1882_2067_ethiopiarhs.py` | `tests/test_gh1882_2067_ethiopiarhs.py:1-131` | Synthetic checks for 9-crop `area_output_94`, `Bellemare-etal13` labels, and `food1` Horse Beans | yes | keep untouched |
| `_erhs_1994a_horsebeans_audit.py` | `lsms_library/_erhs_1994a_horsebeans_audit.py` | Standalone, unimported audit module | `tests/test_gh1882_erhs_1994a_horsebeans_archive.py` | **new** (zero runtime / cache-hash coupling) |

## §3 Definitions & conventions in force

- `STANDING.md` §§3–4; `lsms_library/data_info.yml` (`crop_production`, `plot_features`, `food_acquired`).
- `_/CONTENTS.org`:
  - `1994a — Horse Beans and the harvest period (GH #1882)` (lines 1720–1761):
    documents 9-crop `area_output_94.tab`, `food1.dta` code 122 (`Horse Beans`),
    `Bellemare-etal13` (`Horse Beans -> Beans`, `Haricot Beans -> Pulses`),
    `_dataverse_archive/r1p2s4t5.tab` (`q24_1`, `q24_1a`, `q24_1b`), and the
    previously unresolved reference interval.
  - `2026-12-21 — crop_production(labels='Aggregate')` (GH `#1964`, lines 1804–1827):
    documents `land1all.tab` intercropping area-division rule and earlier
    `3,018 of 3,221` positive-cell area reconciliation against `area_output_94`.
  - `2026-12-23 — plot_features serves no Irrigated` (GH `#2316`, lines 237–266):
    documents `ERHS_hhquestionnaire_1994a.pdf` Part II Section 1 (`q21_7`).
- `1994a/Documentation/ERHS_hhquestionnaire_1994a.pdf`:
  - Cover (PDF pp. 1, 4): `QUESTIONNAIRE FOR THE FIRST ROUND (JANUARY-MARCH 1994)`.
  - Part II Section 1 (`Land and its use`, PDF pp. 29–30): `q21_2` plot-use
    codes (`1` last Kiremt/Meher only, `2` last Belg only, `3` both Meher and
    Belg); printed crop codes (`9 = BEANS`, `13 = PULSES`, `14 = LENTILS`).
  - Part II Section 4 (`CROP OUTPUT AND SALES - MEHER`, PDF pp. 42–43):
    annual crops = `Meher harvest 1986` (EC = Aug–Dec 1993 / Jan 1994);
    permanent crops = `since the beginning of Meskerem 1986` (11 Sept 1993).
  - Part II Section 5 (`CROP OUTPUT AND SALES - BELG`, PDF pp. 44–45):
    annual crops = `Belg harvest 1985` (EC = 1993 short rains); permanent crops =
    `last 12 months, excluding any quantities mentioned for Meher harvest in previous section`.
  - Part II Section 6 (`RECALL ON PREVIOUS HARVESTS`, PDF pp. 46–47): Meher 1985 EC
    and Belg 1984/85 EC for two most important crops.
- `1994a/Documentation/Overview and Acknowledgements and Data Description.pdf`:
  - Sec. 2 vi (p. 5): Ethiopian Calendar is 7 years 8 months behind Gregorian;
    1 Meskerem = 11 September (12 Sept in leap year).
  - Table 2 (p. 10): lists `beans` as a main crop in Debre Berhan and Yetmen.
  - Table 3 (p. 11): per-village Main Harvest months (Aug–Jan) and actual
    Round-1 fieldwork dates (March–July 1994).
  - Sec. 6 (p. 17): agricultural aggregate zip covers `the principal crops grown by these households`.
- `1994a/Documentation/Codepridp1item1234.SPS`: crop-code recode of
  `q16_5c` (Part I Section 6, not the harvest item `q24_1`) into unified `item1234`: keeps `9` (`BEANS` -> `9 = horse beans`),
  **collapses `13` (`PULSES`) into `9`**, and maps extended codes
  `24->52` (`haricot beans`), `31->40` (`chick peas`), `32->41` (`cow peas`),
  `60->47` (`guaya`), `64->44` (`adenguare`).

## §4 Invariants & assumptions

- Per `STANDING.md` §4: sanctioned `local_tools.get_dataframe` and `paths.*`
  only (they fetch a blob that is not cached); no DVC CLI, no in-tree raw
  sources, no edits to `ethiopiarhs.py`, `data_scheme.yml` or `1994a/_/data_info.yml`.
- **Zero served-value mutation & zero cache-hash movement**: `_erhs_1994a_horsebeans_audit.py`
  must not be imported by `lsms_library/__init__.py`, `country.py`,
  `transformations.py`, `_build_registry.py`, or any EthiopiaRHS runtime code.
  All 18 `EthiopiaRHS` country cache hashes and 144 wave input hashes remain
  identical to base `c0d350ba1`.
- **Composite household key**: always join on both numeric PA (`q1c` / `paid`)
  and within-PA household number (`hhid` / `q5`).
  `area_output_94.tab` carries both spellings; they are compared row by row.
- **L1 cache boundary**: country-root `EthiopiaRHS/_dataverse_archive.dvc`
  (`109ab1bf475b0ae025e3ebbb5fdf83e3.dir`, 251 files) is outside wave-level
  L1 scopes (`EthiopiaRHS/1989`..`2009`). The audit reports whether it is
  there. The raw-harvest helpers have never run on real rows.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| Wave-level raw `.tab`/`.dta` reads | reuse `local_tools.get_dataframe` | Enforces L1 cache and blocks untrusted in-tree sources |
| Served `1994a` `crop_production` | reuse `Country('EthiopiaRHS')['1994a'].grab_data('crop_production')` | Verifies exact `3,404`-row baseline unchanged |
| Inventory, `land1all` vs `area_output_94` reconciliation, Belg/Meher season check, `.SPS` parser, and raw-harvest (`r1p2s4t5`) reconciliation helpers | new (`_erhs_1994a_horsebeans_audit.py`) | Standalone, unimported diagnostic module with offline + L1 tests |

## §6 Open questions for the maintainer

- **Archive projection needed to close raw-harvest leg**: `_dataverse_archive.dvc`
  (`109ab1bf475b0ae025e3ebbb5fdf83e3.dir`, 251 files, containing `r1p2s4t5.tab`
  and `conv_rev.tab` / `conv.tab`) is not projected under wave-level L1 scopes.
  Once it is, `reconcile_raw_harvest_with_aggregate()` and
  `summarize_raw_harvest_pulses()` can be run on it (the runner does not call them) to
  check `r1p2s4t5.tab` code `9` (`Beans`) vs code `13`
  (`Pulses`) quantities, units, kg conversions, and 9-crop `*prd94` reconciliation.
- **Tier-C policy decision for `1994a` `crop_production`**:
  - Option A (keep 9-crop `area_output_94.tab` as served): document the
    questionnaire windows, the unstated interval of the totals, and
    the `*ha94` slots 1–4 / Belg-only (`q21_2 == 2`) inclusion; leave
    Horse Beans missing in `1994a` `crop_production`.
  - Option B (supplement or replace from `_dataverse_archive/r1p2s4t5.tab` once
    audited): requires resolving (i) unit-to-kg conversion (`conv_rev.tab`),
    (ii) whether code `13` (`PULSES`) is kept separate from code `9` (`BEANS` /
    Horse Beans) rather than merged per `Codepridp1item1234.SPS`, and
    (iii) cross-wave comparability (all 5 `area_output_*` files omit pulses).

---
### Phase 3 — verification

- `lsms_library/_erhs_1994a_horsebeans_audit.py` — OK (§§2, 4, 5): standalone
  unimported diagnostic module using sanctioned `local_tools.get_dataframe` and
  `paths.countries_root` / `paths.data_root`; zero runtime or cache-hash coupling.
- `tests/test_gh1882_erhs_1994a_horsebeans_archive.py` — OK (§§3, 4, 5):
  offline synthetic unit tests (9-crop raw-to-aggregate reconciliation, pulse &
  Horse-Bean coverage/unit checks, household key join validation, AST +
  `_build_registry` closure + deterministic 64-hex zero-hash-coupling proof) plus
  `@pytest.mark.requires_s3` held-data L1 tests pinning every wave-level count,
  `3,230 / 3,230` machine-epsilon `land1all` slots 1–4 -> `area_output_94`
  `*ha94` match, `0 / 69` Belg-only Maize households with positive `*prd94` (an association,
  not an identification of the source section), Horse Beans / pulses listing & `food1` cross-check, `.SPS` recodes, Stata file header, and
  explicit L1 availability status for `_dataverse_archive.dvc`.
- Cache-hash & hygiene invariants — OK (§4): `0 / 18` EthiopiaRHS country cache
  hashes and `0 / 144` wave input hashes moved vs `c0d350ba1`; `find lsms_library/countries -name '*.parquet'`
  empty; `scripts/api_surface_audit.py --strict` exit 0.

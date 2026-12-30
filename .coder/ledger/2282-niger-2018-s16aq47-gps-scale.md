# Prior-Art Ledger — GH #2282 Niger 2018-19 & 2021-22 `plot_features` `s16aq47` GPS Scale Diagnosis

> Inherits the repo §0 standing baseline in [STANDING.md](STANDING.md),
> `CLAUDE.md`, and `lsms_library/data_info.yml`.

**Search tier used:** ripgrep + git + sanctioned local L1 reads (`get_dataframe`
and read-only metadata/document inspection over the projected `Niger/2018-19`
and `Niger/2021-22` L1 cache). No GitNexus tool invoked.

## §1 Task, restated
Diagnose whether Niger's EHCVM agriculture parcel GPS-area variable `s16aq47`
in `2018-19` (`s16a_me_ner2018.dta`) and `2021-22` (`s16a_me_ner2021.dta`) mixes
hectares and square metres (`m^2`), establish Niger's own questionnaire, DDI,
BID, and Stata-header evidence (following the GH `#1531` Benin/Togo/Guinea-Bissau
precedent), test the `10,000x` (`m^2 -> ha`) hypothesis against the farmer's own
area estimate (`s16aq09a`/`s16aq09b`) and downstream `yield_kg`, and deliver a
zero-cache-impact diagnostic module (`lsms_library/_niger_s16a_gps_audit.py`),
synthetic + held-data tests (`tests/test_gh2282_niger_s16a_gps_scale.py`), a
proposed `Niger/_/CONTENTS.org` addition (written to evidence to avoid open-PR
conflicts), and a narrowed Tier-C maintainer policy decision for `Area`,
`MeasuredArea`, and `yield_kg`. Served `Niger.plot_features()` values and all
33 Niger table cache hashes must remain unchanged until the maintainer rules.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `plot_features_for_wave` | `lsms_library/countries/Niger/_/niger.py:276` | Builds EHCVM `plot_features` (`Area`, `MeasuredArea`, `GPSMeasured`, `AreaSelfReported`, `(0, 1000]` ha `#327` clamp) | yes (`tests/test_gh2187_niger_ecvma_plot_features.py` & Niger suite) | cite only; do NOT edit (PR conflict & pre-ruling freeze) |
| `2018-19/_/plot_features.py`, `2021-22/_/plot_features.py` | `lsms_library/countries/Niger/{2018-19,2021-22}/_/plot_features.py` | Wave builders binding `s16aq47`, `s16aq45`, `s16aq09a`, `s16aq09b` | yes | reuse wave outputs via `Country('Niger')[wave].plot_features()` |
| `harvest_kg`, `yield_kg` | `lsms_library/transformations.py:8055,8466` | Computes parcel `Harvest_kg` and `Yield_kg = Harvest_kg / Area` (literal land key for Niger) | yes | reuse directly in policy simulations; do NOT edit |
| `get_dataframe` | `lsms_library/local_tools.py` (STANDING §2/§4) | Sanctioned L1/parquet reader | yes | reuse for all `.dta` reads |
| `countries_root` | `lsms_library/paths.py` (STANDING §4) | Respects `LSMS_COUNTRIES_ROOT` | yes | reuse for Niger source path resolution |
| `Country._table_cache_hash` / `framework_imports_fingerprint` | `lsms_library/country.py:7026`, `lsms_library/_build_registry.py:851` | Content-hash cache gates and build-closure fingerprint | yes | reuse to assert `0/33` Niger cache hashes moved |
| `audit_s16a_gps_scale_frame`, `audit_niger_s16a_gps_waves`, `simulate_niger_area_yield_policies` | `lsms_library/_niger_s16a_gps_audit.py` | Pure-DataFrame + held-wave `s16aq47` scale audit and policy simulator | new (`tests/test_gh2282_niger_s16a_gps_scale.py`) | new (top-level diagnostic module; zero build-closure coupling) |

## §3 Definitions & conventions in force
- **Canonical `plot_features` schema**: `Area` is in hectares (`lsms_library/data_info.yml:1015+`; STANDING §3); `AreaUnit` records the survey/served unit (`'hectares'` for EHCVM); `MeasuredArea` is optional canonical float (GPS reading alone, never farmer fallback); `GPSMeasured` is optional bool declared in `lsms_library/countries/Niger/_/data_scheme.yml:226–234`.
- **EHCVM identifier convention**: `v = grappe`, `i = 'E_' + grappe + '0' + menage.zfill(2)`, `plot_id = '{s16aq02}_{s16aq03}'` (`lsms_library/countries/Niger/_/CONTENTS.org:10–13,1603–1604`; `niger.py:21–48`).
- **GH `#2187` & `#327` in `Niger/_/CONTENTS.org` (lines 1612–1637)**: `MeasuredArea` serves `s16aq47` on `s16aq45 == 1` under the `(0, 1000]` ha clamp; `Area` takes `s16aq47` where `(s16aq45 == 1) & s16aq47.notna()`, else `s16aq09a` converted by `s16aq09b` (`1 -> x1`, `2 -> /10000`), then clamps to `(0, 1000]` ha (so both the 5 `s16aq47 == 0` rows and the 8 `s16aq47 > 1000` rows in `2018-19` become `NA` on both `MeasuredArea` and `Area`).
- **GH `#2282` open note in `Niger/_/CONTENTS.org` (lines 1630–1637)**: Records that in `2018-19`, 22 readings exceed 100 ha (8 exceed 1,000 and are NA), and 26 at or under 1,000 ha are `> 1,000x` farmer's estimate; in `2021-22`, 0 exceed 100 ha and 1 is `> 1,000x`; cites `Benin/_/CONTENTS.org:1063–1067` ("`=s16aq47=` holds two scales").
- **GH `#1531` own-instrument precedent** (`Benin/_/CONTENTS.org:1162–1215`, `.coder/ledger/1531-benin-togo-own-instruments-20261110.md`, `.coder/ledger/1531-remote-task.md`): Own questionnaire wording (`16A.47` explicitly asks hectares) is separate from unitless released Stata variable labels (`s16aq47` has no unit and no `s16aq47a` sibling in Niger, Benin, and Togo; only Guinea-Bissau has a separate `s16aq47a` in m²). Printed wording alone does not authorize silent conversion without an explicit maintainer policy ruling.
- **ECVMA `#2364` contrast (`Niger/_/CONTENTS.org:7758–7778`, `Niger/_/derivations.yml:1317–1354`)**: Pre-EHCVM ECVMA waves (`2011-12`, `2014-15`) asked both areas in m² and had 11 `>1,000x` rows per wave with no round-wide unit error; rulings took named-parcel derivation keys (`Niger::plot_features::second-visit-gps-area`) and `AreaCheck` flags rather than a blanket rewrite.

## §4 Invariants & assumptions
- All STANDING §4 I/O invariants apply: read `.dta` through `get_dataframe`, resolve paths via `countries_root()`, never call DVC CLI or S3/network, and target pandas 3.0.
- **Zero cache-hash movement**: placing any `.py` file inside `lsms_library/countries/Niger/_/` invalidates all 33 Niger table cache hashes (because `Country._table_cache_hash` hashes `_/niger.py` and country-dir helpers). The new diagnostic module MUST live at `lsms_library/_niger_s16a_gps_audit.py` and MUST NOT be imported by `Niger/_/niger.py`, `Niger/_/plot_features.py`, or any wave `plot_features.py`.
- **Conflict-avoidance freeze**: do NOT edit `Niger/_/CONTENTS.org`, `Niger/_/niger.py`, `Niger/_/data_scheme.yml`, `Niger/_/missing_codes.yml`, or `lsms_library/transformations.py` in git (open PRs `#2692`, `#2693`, `#2695`).
- **Pre-ruling data freeze**: do NOT mutate served `Niger.plot_features()` values prior to maintainer Tier-C ruling.
- **Scoped L1 environment**: `$LSMS_DATA_DIR/dvc-cache` projects `Niger/2018-19` and `Niger/2021-22` only; call wave-level `Country('Niger', preload_panel_ids=False)[wave].plot_features()` / `.crop_production()` rather than `Country('Niger').plot_features()` (which triggers `sample()` over all 4 waves including unprojected ECVMA waves).
- **Critical empirical discovery**: the `34` rows in `2018-19` (`1` in `2021-22`) with `s16aq47 / farmer_ha in [10^3, 10^5]` are **NOT** a single mechanism. They split cleanly with zero overlap on `s16aq47` and `s16aq09a/b` into:
  1. **23 verified `m^2`-in-`s16aq47` rows** in `2018-19` (`0` in `2021-22`): `s16aq47` in `[16.4026, 15,979.9]` (`8 > 1,000` clamped by `#327`, `14` in `(100, 1,000]`, `1` at `16.4026`), `farmer_ha >= 0.004 ha`, `19/23` in Agadez vague 1 (`grappes 15, 47, 51`), including `9` exact `10,000.000x` copies in `grappe 15` (`s16aq47 == s16aq09a` verbatim). Yield checks on all 4 rows with convertible `Harvest_kg` confirm `s16aq47 / 10,000` restores realistic yields (`0.10 -> 1,003.6 kg/ha` maize, `0.029 -> 286.6 kg/ha` potato, `0.0013 -> 12.7 kg/ha` cowpea/millet, `0.0007 -> 6.9 kg/ha` wheat).
  2. **11 farmer-unit-miscode rows** in `2018-19` (`0` in `2021-22`): `s16aq47` in `[0.070, 1.859]` ha (already hectares!), while `s16aq09b == 2` (`m^2`) with `s16aq09a` in `{0.50, 1.00, 1.25, 2.00}` (`farmer_ha = 0.00005–0.00020 ha`). Yield checks on both rows with convertible `Harvest_kg` (`80.5 kg/ha` vs `805,406 kg/ha`; `4.2 kg/ha` vs `42,243 kg/ha`) prove `s16aq47` is hectares and dividing it by `10,000` would corrupt valid data.
  3. **1 dissonant small-estimate row** in `2021-22` (`0` in `2018-19`): `grappe 151, menage 13, 1_1` (`s16aq47 = 5.3783 ha`, `s16aq09a = 50 m^2 = 0.005 ha`, `ratio = 1,075.7`, `Harvest_kg = 1,512 kg`). Raw `s16aq47` gives `281.1 kg/ha` (matching the 2021-22 wave median `233.7 kg/ha`), whereas dividing by `10,000` yields an absurd `2,811,297 kg/ha`.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| raw `s16a`/`s00` reading | reuse `get_dataframe` + `countries_root()` | STANDING §2/§4 invariant |
| wave `plot_features` & `crop_production` | reuse `Country('Niger', preload_panel_ids=False)[wave]` | avoids rebuilding logic or mutating served tables |
| `Harvest_kg` / `Yield_kg` under candidate policies | reuse `lsms_library.transformations.{harvest_kg, yield_kg}` | STANDING §0/§2; guarantees exact parity with served yield route |
| cache-hash invariance check | reuse `Country._table_cache_hash` & `framework_imports_fingerprint` | exact framework gate |
| `s16aq47` scale audit & policy simulator | new (`lsms_library/_niger_s16a_gps_audit.py`) | no existing diagnostic helper separates `gps_in_m2` from `farmer_unit_miscode` / `farmer_est_dissonant` and simulates Tier-C policies |

## §6 Open questions for the human
- **Tier-C maintainer policy ruling for GH `#2282` (`Niger` `2018-19` `plot_features`)**:
  - **Option (a) [Recommended]**: Divide the **23 verified `m^2`-in-`s16aq47` rows** (`s16aq45 == 1`, `ratio in [10^3, 10^5]`, `s16aq47 >= 10.0` — or equivalently `ratio in [10^3, 10^5]` excluding `s16aq09b == 2 & s16aq09a <= 10` and `s16aq47 < 10`) by `10,000` before the `#327` clamp under a registered derivation key (e.g., `Niger::plot_features::gps-m2-to-hectares`), updating both `Area` and `MeasuredArea` (recovering the 8 `#327`-clamped rows and fixing the 15 served rows, lowering 2018-19 total served `Area` from `20,455.56` to `13,588.27 ha` and `MeasuredArea` max from `776.29` to `60.00 ha`, while leaving the 11 farmer-unit-miscode rows in 2018-19 and all 5,729 rows in 2021-22 untouched).
  - **Option (b1 / b2)**: Withhold the 23 verified `m^2` rows to `NA` on `MeasuredArea` and either fall back to clamped `farmer_ha` on `Area` (`b1`, 23 `Area` cells moved, 15 `MeasuredArea` cells nulled) or set `Area` to `NA` too (`b2`, 15 `Area` and 15 `MeasuredArea` cells nulled, losing 2 `yield_kg` rows).
  - **Option (c)**: Preserve native `s16aq47` values with a diagnostic flag (e.g., `AreaCheck`), leaving 15 `m^2` rows inflating 2018-19 total served `Area` by `+6,867 ha` (`+50.5%`).
  - Secondary question: should the 11 `2018-19` `farmer_unit_miscode` rows (`s16aq09b == 2`, `s16aq09a in [0.5, 2.0]`) be tracked in a separate follow-up for `AreaSelfReported` only (leaving `Area` / `MeasuredArea` untouched)?

---
### Phase 3 — verification (filled at task end)
- `lsms_library/_niger_s16a_gps_audit.py` — **OK (anchored on §§2–5)**: pure-DataFrame and held-wave diagnostic helpers using sanctioned `get_dataframe`, `countries_root`, `harvest_kg`, and `yield_kg`; zero mutation of served tables; zero import coupling to any Niger build script (`0/33` cache hashes moved).
- `tests/test_gh2282_niger_s16a_gps_scale.py` — **OK (anchored on §§3–5)**: offline unit tests (`-m "not requires_s3"`) cover bimodal `ha` vs `m^2` separation, `farmer_unit_miscode`, `farmer_est_dissonant`, grey zone, `#327` clamp interaction, policy simulation, and `0/33` cache-hash invariance; `@pytest.mark.requires_s3` held-data tests pin exact `2018-19` and `2021-22` counts, quantiles, and yield/policy outcomes.
- `$SUCODER_DISPATCH_EVIDENCE_DIR/contents_addition.org` & `report.md` — **OK (anchored on §§1, 3, 4, 6)**: preserves conflict-avoidance freeze on `Niger/_/CONTENTS.org` and all PR-conflict files while documenting verbatim `CONTENTS.org` / Benin `#1531` / held Niger questionnaire / DDI / BID citations and the full empirical evidence packet.

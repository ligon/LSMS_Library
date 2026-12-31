# Prior-Art Ledger — GH #1531 GPS Plot-Area Scale, Export-Field (`s16aq47` vs `s16aq47a`), and `farm_size`/`yield_kg` Policy Audit in Togo, Benin, and Guinea-Bissau

> Per-task ledger inheriting the repo §0 baseline in [STANDING.md](STANDING.md),
> `CLAUDE.md`, `lsms_library/data_info.yml`, and the prior documentary/header
> ledgers [1531-remote-task.md](1531-remote-task.md) and
> [1531-benin-togo-own-instruments-20261110.md](1531-benin-togo-own-instruments-20261110.md).

**Search tier used:** ripgrep + git + direct source inspection (`gitnexus` not invoked).
**Pinned commit:** `a7a1d18e50acb7244a581c735870822e5d8ee580`.

---

**Status.** The two policies simulated here predate the 2026-12-31 ruling on #1531 and
neither implements it. The ruling asks for a rescaled value within `[0.25, 4]` of the
farmer's, `s16aq47a` where Guinea-Bissau has it, and no `Area` for an uncorroborated
`s16aq47` above 100, with the farmer's estimate kept separately. Policy 1 uses
`[0.1, 10]` and a cutoff of 500, and both fall back to the farmer's estimate in `Area`.

## §1 Task, restated

Conduct a read-only audit across all six EHCVM
waves of `Guinea-Bissau` (`2018-19`, `2021-22`), `Benin` (`2018-19`, `2021-22`),
and `Togo` (`2018`, `2021-22`) — the three countries held off
`transformations.yield_kg(on='parcel')`'s literal land-key route by
`_YIELD_LAND_ROUTE_HELD` (GH #1460 / #1531). Specifically:

1. Quantify the empirical relationship between `s16aq47` (unitless GPS area)
   and `s16aq47a` (explicitly labelled `em m2`) on all `1,191` dual-present rows
   of `Guinea-Bissau 2018-19` `s16a_me_gnb2018.dta`, compare `s16aq47` on the
   `3,612` `q47`-only rows (`vague 1` vs `vague 2`) against farmer-declared plot
   area (`s16aq09a` / `s16aq09b`), and inspect `Guinea-Bissau 2021-22`
   `s16a_me_gnb2021.dta` (`plot_features` not wired at `a7a1d18e5`).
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
   regression tests `tests/test_gh1531_ehcvm_gps_plot_area_tgo_ben_gnb.py`.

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
| `_malawi_plot_area_unit_audit.py` | `lsms_library/_malawi_plot_area_unit_audit.py:1` | Precedent for an unimported read-only plot-area audit module | `tests/test_gh1977_malawi_plot_area_units.py` | follow pattern (new module for EHCVM #1531) |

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
- **Static isolation**: no library module or build closure reaches `lsms_library/_ehcvm_gps_area_nonisa_audit.py` (no before/after hash comparison was made).
- **Exact baseline parity & nullable-unit quirk**: Current `plot_features_for_wave` runs `est_raw.where(est_unit != 2, est_raw / 10000)` on nullable `Int64`, which evaluates `pd.NA != 2` as `<NA>` (falsy) and divides 1 `Guinea-Bissau 2018-19` row (`s16aq09a=15, s16aq09b=NA`) by `10,000` (`0.0015 ha`). The baseline reproduces it at `a7a1d18e5`; a builder that adopts the ruling will differ from it by design. The candidate policies require explicit unit code `in {1, 2}`.
- **Togo 2018 4-row all-NA drop**: `s16a_me_tgo2018.dta` has `9,557` valid plot rows; `Country('Togo').plot_features()` serves `9,553` `2018` rows because `4` rows are already all-NA across all 8 raw `s16a` payload columns at source and are dropped by `Country._finalize_result`'s `dropna(how='all')`.
- **Site Q self-masking**: In `Guinea-Bissau 2018-19` (`p90 = 497.2 ha`) and `Benin 2018-19` (`p90 = 113.1 ha`), `m²`-contaminated plots in `(100, 1000]` inflate `p90` above `100 ha` so `100 × p90 > 1,000 ha` exceeds the `#327` clamp and Site Q flags **0** high-tail rows!

---

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| Raw `s16a` / `s00` reading | reuse `get_dataframe` + `countries_root` | STANDING §2/§4 sanctioned IO |
| Baseline served tables | reuse `Country(c).plot_features()`, `crop_production()`, `cluster_features()`, `updated_ids` | served tables, compared with the baseline |
| Household farm size | reuse `transformations.farm_size` | §0/§2 canonical transform |
| `#1460` yield counterfactual | reuse `transformations.yield_kg(..., on='plot')` | Exact literal land-key route held by `_YIELD_LAND_ROUTE_HELD` |
| Site Q high/low screen | reuse `quantity_audit.implausible_quantities` | Exact served Site Q definition |
| Audit module | new `lsms_library/_ehcvm_gps_area_nonisa_audit.py` | Unimported diagnostic module scoped to GH `#1531` (mirrors `_malawi_plot_area_unit_audit.py`) |

---

## §6 What the audit measured

A ratio of 1,000 to 100,000 between `s16aq47` and the farmer's hectares is consistent
with square metres. It does not establish a record's unit.

1. **Guinea-Bissau.** Of positive `s16aq47`, 3,775 of 4,027 in 2018-19 and 5,990 of 6,224
   in 2021-22 are above 100.
   - On the 1,191 rows of 2018-19 with both fields, `s16aq47` is 0 on 653, equals
     `s16aq47a` on 33, and lies in `(1,000, 35,000]` on 232 and `[50,000, 70,000]` on 231.
     No row has it within 1% of `s16aq47a / 10,000`. The two fields do not carry one
     measurement in two units.
   - In 2018-19, 662 values in `[20,000, 30,000]` and 302 in `[50,000, 70,000]` hardly
     vary within a cluster (median CV 1.3% and 1.1%, against 48% in `(100, 1,000]`) and
     rise with latitude (correlation 0.71 and 0.79). That is odd for plot areas. It does
     not show what the numbers are. In 2021-22 the same bands hold 118 and 188 values,
     again with little variation, and the correlations are 0.15 and 0.46.
   - Policy 1 divides 435 of those 2018-19 values (387 and 48) by 10,000 because the
     result falls near the farmer's area. It keeps 350 values in `(100, 500]` as hectares.
     The ruling's narrower range and 100 cutoff bear on both groups.
2. **Benin.** 1,424 plots in 2018-19 and 1,034 in 2021-22 have a ratio of 1,000 to
   100,000. A further group in `(100, 500]` does not: Policy 1 keeps 334 and 141 of them as
   hectares, and mean `Area` stays at 13.1 and 6.5 ha, against 2.5 and 1.8 under Policy 2.
3. **Togo.** 1,753 plots in 2018 have a ratio of 1,000 to 100,000. Of 1,803 values above
   100, 1,528 exceed the 1,000 ha clamp. Site Q's high flags on `Area` go from 244 to 33
   under Policy 1 and 4 under Policy 2. In 2021-22 no value exceeds 100 and neither policy
   changes a row. That is no reading of the unit of any one record.

The yield figures join plots directly (`on='plot'`). They say nothing about releasing the
`#1460` hold, whose parcel route has to be run once the builders follow the ruling.

---

### Phase 3 — verification

- `lsms_library/_ehcvm_gps_area_nonisa_audit.py` — **OK (anchored on §§2–5)**: read-only, not imported by a library module; reuses `get_dataframe`, `countries_root`, `Country`, `transformations.farm_size`, `transformations.yield_kg`, `quantity_audit.implausible_quantities`; baseline `Area` equal to the served one in the five wired waves at `a7a1d18e5`, with every key accounted for.
- `tests/test_gh1531_ehcvm_gps_plot_area_tgo_ben_gnb.py` — invented frames, static reachability checks, and `requires_s3` counts for the three countries. Policies are compared with a baseline computed from the source, so the tests do not depend on what the builders serve.

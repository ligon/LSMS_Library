# Prior-Art Ledger — GH #1009: Panama `Region` Lookup Pre-Ruling Geography & Survey-Domain Audit

> Per-task ledger for GH `#1009` (`Panama: Region-market food variants lack a
> geography lookup`). Inherits the repo §0 baseline in
> [STANDING.md](STANDING.md) — cites it, `CLAUDE.md`,
> `lsms_library/data_info.yml`, and `lsms_library/countries/Panama/_/CONTENTS.org`
> rather than duplicating them.

**Search tier used:** ripgrep + git (floor).

## §1 Task, restated
Diagnose and document the source-backed geography, survey-domain, and PSU
cluster structure across all three wired `Panama` waves (`1997`, `2003`, `2008`)
prior to a maintainer ruling on GH `#1009`. Currently, neither `Panama`'s
`sample` nor any `cluster_features` table declares `Region`, so
`Country('Panama').food_expenditures(market='Region')`,
`food_prices(market='Region')`, `food_quantities(market='Region')`, and
`Feature('food_expenditures')(['Panama'], market='Region')` fall back to the
single national market `'Panama'` with `MarketFallbackWarning` and
`df.attrs['market_fallback']` (GH `#1913`). This task delivers a standalone,
unimported, read-only diagnostic module
(`lsms_library/_panama_region_lookup_audit.py`), offline and held-data tests
(`tests/test_gh1009_panama_region_lookup.py`), and a pre-ruling evidence report
without modifying any `Panama` config file or moving any cache hash.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `Country._add_market_index` | `lsms_library/country.py:5346` | Resolves `market=` (`'Region'`) from `sample()` on `(i, t)` first, falling back to `cluster_features()` on `(t, v)`, then to national market `self.name` with `MarketFallbackWarning` + `df.attrs['market_fallback']` (GH `#1913`). | yes | reuse (inspect & simulate) |
| `Country._market_lookup` | `lsms_library/country.py:4992` | Builds `(t, v) -> m` lookup from `cluster_features()`, dropping duplicates on `(t, v)` (`drop_duplicates(subset=['t', 'v'])`). | yes | reuse (audit invariant) |
| `Country._valuation_geo` | `lsms_library/country.py:5250` | Reads coarse geographic rungs (`District`, `Region`) from `cluster_features()` (not `sample()`) for `food_expenditures(valuation=...)`. | yes | reuse (cite in ruling options) |
| `MarketFallbackWarning` | `lsms_library/country.py:14707` | Warning emitted when `market='Region'` falls back to national market. | yes | reuse (pin baseline) |
| `panama.v` | `lsms_library/countries/Panama/_/panama.py:7` | Formats `upm` via `format_id` for `sample.v`. | yes | inspect only (do not edit) |
| `panama.regional_data` | `lsms_library/countries/Panama/_/panama.py:63` | Unreferenced legacy helper (`groupby(hhid).agg({provinces: 'first'})`); does not register a live `Region` lookup. | no | inspect only (document) |
| `Panama/{1997,2003,2008}/_/data_info.yml` | `lsms_library/countries/Panama/*/\_/data_info.yml` | Declares `sample` (`i: form` / `hogar`, `v: upm`, `weight`/`panel_weight`). No `Region` or `cluster_features`. | yes | inspect only (do not edit) |
| `Panama/1997/_/1997.py` | `lsms_library/countries/Panama/1997/_/1997.py:4` | Verifies unique non-missing `form` and `E97BASE2.upm == INFORM.upm` on matched 1997 forms. | yes | inspect only |
| `Guatemala/_/data_scheme.yml` (`cluster_features`) | `lsms_library/countries/Guatemala/_/data_scheme.yml:27` | Precedent (GH `#323`) for composite PSU `v` so `(t, v) -> (Region, Rural)` is 1-to-1 with zero collapsed clusters. | yes | cite |
| `get_dataframe`, `format_id` | `lsms_library/local_tools.py` | Sanctioned source reader and ID formatter (per `STANDING.md §2/§4`). | yes | reuse |
| `countries_root` | `lsms_library/paths.py` | Config/data root honoring `LSMS_COUNTRIES_ROOT` (per `STANDING.md §4`). | yes | reuse |
| `_build_registry._BUILD_TRANSFORMS`, `_closure_parts` | `lsms_library/_build_registry.py:782` | Build-closure hashing machinery; used to prove zero cache-hash coupling. | yes | reuse |
| `_panama_region_lookup_audit` | `lsms_library/_panama_region_lookup_audit.py` | Standalone, unimported pre-ruling audit module for Panama 1997/2003/2008 geography, PSU homogeneity, and `market='Region'` simulations. | yes (`tests/test_gh1009_panama_region_lookup.py`) | new (diagnostic only) |

## §3 Definitions & conventions in force
- **Canonical `cluster_features` and `sample` schema**: `lsms_library/data_info.yml:115,986-995` — `cluster_features` has canonical index `(t, v)` with required `Region` and `Rural`; `sample` has index `(i, t)` with `v` (and optional `Region`, `Rural`, `strata`, weights). Per `STANDING.md §3`.
- **ENV-97 five study domains vs ad-hoc collection regions**: `lsms_library/countries/Panama/_/CONTENTS.org:108-145` — `pn97bif.pdf` Cuadro No. 1 footnote (a) defines five study domains (`Metropolitana`, `Occidental`, `Central` excluding `Indígena` and `Difícil Acceso`) whose boundaries *"do not coincide with the Collection Regions created ad hoc for fieldwork"*.
- **ENV-03 non-indigenous province domains**: `lsms_library/countries/Panama/_/CONTENTS.org:205-230,275-296` — `pan03bif.pdf` states that the province domains exclude areas inhabited mainly by indigenous peoples (placed into domain 15, `Área Indígena`, spanning the 3 Comarcas plus indigenous pockets in 5 provinces). Note microdata distinction: `E03BASE.doprov20` / `dom2003` exclude indigenous households from provinces (`406` HH in `Área Indígenas`), whereas administrative `prov` (`12`) / `rprov` (`10`) keep non-Comarca indigenous households (`95` in 2003, `89` in 2008) inside their provinces.
- **ENV-08 two-sub-universe partition**: `lsms_library/countries/Panama/_/CONTENTS.org:320-335,398-425` — `muestra.pdf` splits the universe into non-indigenous vs indigenous (Comarcas + rural indigenous outside Comarcas).
- **1997 `INFORM.DTA` vs `E97BASE2.DTA` 7-form gap**: `lsms_library/countries/Panama/_/CONTENTS.org:933-937,978-984` — `INFORM.DTA` defines all 4,945 sample households (`4,938` match `E97BASE2.DTA`; 7 forms stay in `sample` with missing weights).
- **Missing `Region` lookup**: `lsms_library/countries/Panama/_/CONTENTS.org:1132-1152` — tracks GH `#1009` and notes that neither provinces, study domains, nor fieldwork regions should be silently substituted for one another. Note two updates since `7fa05179`: (i) GH `#1913` replaced the error/exclusion with national-market fallback (`MarketFallbackWarning` + `df.attrs['market_fallback']`), and (ii) bare `upm` is NOT a unique cluster identity in `1997` or `2003` (it resets to `1` per `(region, area)`).
- **Sanctioned IO & Pandas 3.0 rules**: per `STANDING.md §4`.

## §4 Invariants & assumptions
1. **Repo-wide invariants**: per `STANDING.md §4` (sanctioned IO only via `get_dataframe` / `Country` / `Feature` / `countries_root`; never `pyreadstat` or `pd.read_stata`; never edit or move Panama cache hashes; zero `_BUILD_TRANSFORMS` closure coupling).
2. **`v = upm` does not identify one place in 1997 or 2003** (functional dependencies tested; a column constant within a key does not make the key a PSU):
   - In `1997/Data/INFORM.DTA` (`4,945` HH), `upm` runs `1..148` (its minimum is `1` in every `(region, area)` cell, with gaps in 5 of 13, e.g. 28 values up to 29): **73 of 148** `upm` values span up to 8 provinces (`4,109/4,945` HH = `83.1%`), and **77 of 148** span multiple collection regions/areas (`4,195/4,945` HH). The composite key `(region, area, upm)` takes **491** values (the design had 495 PSUs; the difference is not explained here). Province, district, corregimiento, domain and `narea` are constant within it, and there are **0** duplicate `(region, area, upm, viv, hogar)` rows.
   - In `2003/Data/E03BASE.DTA` (`6,363` HH), `upm` runs `1..159` (minimum `1` in every `(region, area)` cell, gaps in one): **103 of 159** `upm` values span up to 8 provinces (`5,927/6,363` HH = `93.1%`). The composite key `(region, area, upm)` takes **798** values (the design had 790 PSUs, so this key may split some, or the sample was enlarged; not resolved). Province, district, corregimiento, stratum and domain are constant within it, and there are **0** duplicate `(region, area, upm, vivno, hno)` rows.
   - In `2008/Data/02hogar.dta` (`7,045` HH), `upm` has **817** values (design: 800 PSUs), and `prov`, `distrito`, `correg`, `area` and `indice` are constant within each.
   - **Architectural consequence**: Wiring `Region` onto `cluster_features` at `(t, v)` WITHOUT first changing `sample.v` in `1997` and `2003` to a composite PSU key would give one province to every household sharing a `upm`: from reading the code, the build collapses `cluster_features` to one row per `(t, v)` with a `GrainCollapseWarning`, and `Country._market_lookup` keeps one label per `(t, v)` (`drop_duplicates`). So the likely result is a wrong label rather than the `MergeError` in `_add_market_index`, which needs two labels to survive on a requested key. Not run. Wiring `Region` onto `sample` at `(i, t)` works immediately for household tables because `Country._add_market_index` reads `sample()` first, though `cluster_features` (needed for `_valuation_geo` and `Feature('cluster_features')`) still requires the `1997`/`2003` PSU-key fix.
3. **1997 source choice (`INFORM.DTA`, not `E97BASE2.DTA`)**: All 4,938 matched forms agree with `0` differences across every geography column (`upm`, `dominio`, `region`, `provinci`, `distrito`, `corregim`, `area`), while the 7 unmatched covers (6 urban `PANAMA`, 1 urban `HERRERA`) exist only in `INFORM.DTA`.
4. **2003 `E03BASE.DTA` `dom1997` label-swap defect**: Code `4` (`'Indígenas'`) holds the `339` non-indigenous `Darién` households (`0` `Rural Indígena`), while code `5` (`'Difícil Acceso'`) holds all `406` `Rural Indígena` households. `dom1997` carries the two labels the wrong way round and should not be used as labelled.
5. **1997 `INFORM.DTA` `area` vs `narea` split**: `63` non-indigenous `Darién` households (`dominio == 5`) are coded `area = 'RURAL'` (2) but `narea = 'Dificil '` (4), bringing `narea == 'Dificil '` (`180`) into agreement with `dominio == 5` (the same `180` households).
6. **1997 pre-Comarca administrative boundaries**: `1997` `provinci` has 9 provinces (codes `1..9`); Comarca Kuna Yala (San Blas) sits inside `COLON` (`distrito == 5`, `58` `INDIGENA` HH), Comarca Emberá inside `DARIEN`, and Comarca Ngöbe-Buglé (created March 1997; the boundary dates here are not from the held files) across `BOCAS DE`, `CHIRIQUI`, and `VERAGUAS`. `2003` and `2008` `prov` have 12 codes (`1..9` provinces + `10` Kuna Yala/San Blas, `11` Emberá, `12` Ngöbe-Buglé).
7. **2008 `02hogar.dta` lacks `dominio`/`region`/`regplan` columns**: Only `prov`, `distrito`, `correg`, `area`, and `indice` (26 values) are present.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Source `.dta` reading | reuse (`get_dataframe`) | Sanctioned reader per `STANDING.md §4`; handles format 104/105 `2^333` doubles cleanly. |
| Household & cluster ID normalization | reuse (`format_id`) | Matches `panama.v()` and `df_data_grabber` idxvar canonicalization. |
| Baseline `market='Region'` behavior | reuse (`Country`, `Feature`, `MarketFallbackWarning`) | Measures exact live `#1913` fallback behavior directly. |
| Build-import check | reuse (`_build_registry._BUILD_TRANSFORMS`, `_closure_parts`) | Shows that no build closure reaches the module. |
| Pre-ruling geography & market simulation helpers | new (`lsms_library/_panama_region_lookup_audit.py`) | Diagnostic-only module; unimported by library/country builders so zero runtime or cache impact. |

## §6 Open questions for the human (maintainer ruling required before wiring)
1. **Canonical `Region` definition for `Panama` (`1997`, `2003`, `2008`)**:
   - *Option A (1st-level `Provincia / Comarca`)*: `9` provinces in `1997`, `12` units (`9` provinces + `3` Comarcas) in `2003`/`2008` via `provinci`/`prov` (canonical Spanish names). Keeps the files' own first-level units (median cross-market `kgvalue` CV `0.1611`, max/min `1.67`); documents the 1997 pre-Comarca boundary change.
   - *Option A2 (10-unit `Provincia / Comarcas Indígenas`)*: Collapses codes `10..12` to `'Comarcas Indígenas'` (matching `E03BASE.rprov`; `9` markets in `1997`, `10` in `2003`/`2008`; median `kgvalue` CV `0.1553`).
   - *Option B (4 Planning Regions, `Región de Planificación`)*: Maps `provinci`/`prov` via `E03BASE.regplan` into `4` regions in every wave (`Metropolitana`, `Central`, `Occidental`, `Oriental`; median `kgvalue` CV `0.1176`). Caveat: shifts 1997 Kuna Yala (`COLON` -> `Metropolitana`, `58` HH) vs 2003/2008 (`Oriental`) and 1997 Veraguas Ngöbe-Buglé (`42` HH -> `Central`) vs 2003/2008 (`Occidental`).
   - *Option C (10-unit non-indigenous Province + `Área Indígena`)*: Matches `E03BASE.doprov20` and `area == 3` in all 3 waves (`10` markets in every wave; median `kgvalue` CV `0.1551`), consistent with ENV's two-sub-universe design, but blends an administrative boundary with an ethnic/sampling domain (explicitly flagged in `#1009`).
   - The CVs are descriptive. Each candidate is measured on the cells its own markets fill, so they are not shares of one price variation and do not rank the options.
   - The names and the 2003 planning regions were checked against the files' value labels, and in 2003 options A2 and C split households exactly as `rprov` and `doprov20` do. Using the 2003 planning regions for 1997 and 2008 is an assumption. `CONTENTS.org` quotes the 2008 sample note's "ocho provincias" as study domains, where the file has nine provinces and three Comarcas; that difference is not resolved here.
   - *Ruled out*: Native `region` (ad-hoc fieldwork regions; splits provinces; absent in `2008`) and native `dominio` / `dom2003` (incompatible across waves; absent in `2008`; `dom1997` in `2003` has swapped codes 4/5).
2. **Host table & `1997`/`2003` `sample.v` composite PSU fix**:
   - Should `Panama` first fix `sample.v` in `1997` and `2003` from colliding raw `upm` (`148` / `159`) to composite `(region, area, upm)` (`491` / `798` values; whether these are the PSUs needs the design documents) and then wire both `cluster_features` (`(t, v) -> Region, Rural`) and `sample.Region` — or wire `sample.Region` at `(i, t)` independently while filing a separate PSU-collision issue for `1997`/`2003` `sample.v`?

---
### Phase 3 — verification (filled at task end)
- `lsms_library/_panama_region_lookup_audit.py` — `OK (anchored on §2, §4, §5)`: standalone, unimported read-only diagnostic module using only sanctioned IO (`get_dataframe`, `format_id`, `Country`, `Feature`, `countries_root`); enters zero `_BUILD_TRANSFORMS` closures and moves zero cache hashes.
- `tests/test_gh1009_panama_region_lookup.py` — `OK (anchored on §2, §4)`: offline synthetic unit tests + `@pytest.mark.requires_s3` held-data verification pinning `18,353` `sample` rows, `1997`/`2003`/`2008` geography inventories, `upm` vs `(region, area, upm)` homogeneity, `dom1997` label-swap, `#1913` `MarketFallbackWarning` baseline, the candidate names against the files' labels, and the one-to-one join to `sample` with equal `v`.
